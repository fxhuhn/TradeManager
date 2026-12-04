"""
Wiederherstellungsdienste (Recovery Phase) für das Trading-System.

Wird beim Systemstart oder nach Verbindungsabbrüchen ausgeführt, um den Zustand offener Orders
in der Datenbank mit den TWS-Orders abzugleichen (Reconciliation) und Offline-Fills zu verarbeiten.

Siehe Datenfluss- und Architekturzusammenhang in app.core.models.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import aiosqlite
import structlog
from ib_async import IB, Order, Trade

from app.core.config import Config
from app.core.db import transaction
from app.core.models import OrderRow, order_row_from_db_row, parse_positive_decimal
from app.services.notifier import TelegramNotifier, build_tree_message
from app.trading.order_builder import (
    get_contract_multiplier,
    normalize_routing_exchange,
    normalize_symbol,
    symbols_match,
)

logger = structlog.get_logger()


def should_requeue_unconfirmed_order(
    order_status: str,
    perm_id: int | None,
    transmitted_at: str | None,
    now_utc: datetime,
    grace_period_seconds: int = 30,
) -> bool:
    """
    Prüft, ob eine lokal als 'Submitted' geführte Order ohne perm_id, die bei TWS fehlt,
    die Grace-Period überschritten hat und als unbestätigt neu eingereiht werden soll.
    """
    if order_status != "Submitted":
        return False
    if perm_id is not None and perm_id > 0:
        return False
    if not transmitted_at:
        return True
    try:
        parsed_time = datetime.fromisoformat(transmitted_at)
    except ValueError:
        return True
    if parsed_time.tzinfo is None:
        parsed_time = parsed_time.replace(tzinfo=UTC)
    now_normalized = (
        now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=UTC)
    )
    elapsed_seconds = (now_normalized - parsed_time).total_seconds()
    return elapsed_seconds >= grace_period_seconds


async def run_recovery(
    database_connection: aiosqlite.Connection,
    interactive_brokers_session: IB,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    trigger_settlement_callback: Callable[[str, str], Coroutine[Any, Any, None]],
    config: Config,
    is_broker_connected: Callable[[], bool] | None = None,
) -> None:
    """
    Führt die Recovery-Phase beim Start der Anwendung durch.

    Gleicht ausstehende lokale Orders mit der TWS ab und veranlasst bei Bedarf
    ein Re-queue oder Settlement.
    """
    if (
        hasattr(interactive_brokers_session, "isConnected")
        and not interactive_brokers_session.isConnected()
    ):
        logger.warning("Recovery skipped: IBKR session is not connected.")
        return

    if is_broker_connected is not None and not is_broker_connected():
        logger.warning(
            "Recovery skipped: Broker WAN connection is inactive (Error 1100/2110)."
        )
        return

    logger.debug("Starting recovery phase")

    active_trades = await fetch_active_orders(
        interactive_brokers_session, config.tws.request_timeout_s
    )
    if active_trades is None:
        logger.warning(
            "Recovery aborted: Timeout fetching active orders from TWS (preventing false ghost cancellations)."
        )
        return

    await fetch_completed_orders(
        interactive_brokers_session, config.tws.completed_orders_timeout_s
    )

    tws_active_orders = {
        trade.order.orderId: trade
        for trade in active_trades
        if not (
            getattr(trade.orderStatus, "status", "") == "PendingSubmit"
            and (getattr(trade.order, "permId", 0) or 0) == 0
        )
    }
    tws_completed_orders = {
        trade.order.orderId: trade
        for trade in interactive_brokers_session.trades()
        if trade not in interactive_brokers_session.openTrades()
    }

    local_orders = await _load_local_pending_orders(database_connection)
    logger.debug("Pending local orders loaded", count=len(local_orders))

    groups_to_requeue = await _reconcile_orders(
        database_connection=database_connection,
        local_orders=local_orders,
        tws_active_orders=tws_active_orders,
        tws_completed_orders=tws_completed_orders,
        interactive_brokers_session=interactive_brokers_session,
        notifier=notifier,
        trigger_settlement_callback=trigger_settlement_callback,
        max_retries=config.app.max_retries,
    )

    for trade_group_id in groups_to_requeue:
        logger.info(
            "Re-queueing trade_group_id after recovery",
            trade_group_id=trade_group_id,
        )
        await queue.put(trade_group_id)

    await reconcile_broker_positions(
        database_connection=database_connection,
        interactive_brokers_session=interactive_brokers_session,
        notifier=notifier,
        trigger_settlement_callback=trigger_settlement_callback,
    )

    logger.debug("Recovery phase completed")


async def fetch_active_orders(
    interactive_brokers: IB, timeout_seconds: float
) -> list[Trade] | None:
    """Ruft offene Orders aktiv von TWS ab und liefert die bestätigte Antwortliste zurück."""
    try:
        result = await asyncio.wait_for(
            interactive_brokers.reqOpenOrdersAsync(), timeout=timeout_seconds
        )
        if isinstance(result, list):
            return result
        return list(interactive_brokers.openTrades())
    except TimeoutError:
        logger.warning("Timeout waiting for active orders from TWS")
        return None


async def fetch_completed_orders(
    interactive_brokers: IB, timeout_seconds: float
) -> None:
    """Ruft abgeschlossene Orders asynchron von TWS ab."""
    try:
        await asyncio.wait_for(
            interactive_brokers.reqCompletedOrdersAsync(apiOnly=False),
            timeout=timeout_seconds,
        )
    except TimeoutError:
        logger.warning("Timeout retrieving completed orders from TWS")


async def _load_local_pending_orders(
    database_connection: aiosqlite.Connection,
) -> list[OrderRow]:
    """Lädt alle ausstehenden Orders (Created, PreSubmitted, Submitted) aus der DB."""
    local_orders: list[OrderRow] = []
    query = """
        SELECT order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
               symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name,
               status, retry_count, transmitted_at
        FROM orders
        WHERE status IN ('Created', 'PreSubmitted', 'Submitted')
    """
    async with database_connection.execute(query) as cursor:
        async for row in cursor:
            local_orders.append(order_row_from_db_row(row))
    return local_orders


async def _reconcile_orders(
    database_connection: aiosqlite.Connection,
    local_orders: list[OrderRow],
    tws_active_orders: dict[int, Trade],
    tws_completed_orders: dict[int, Trade],
    interactive_brokers_session: IB,
    notifier: TelegramNotifier,
    trigger_settlement_callback: Callable[[str, str], Coroutine[Any, Any, None]],
    max_retries: int = 3,
) -> set[str]:
    """Gleicht die ausstehenden lokalen Orders ab und gibt neu einzureihende Trade-Gruppen zurück."""
    groups_to_requeue: set[str] = set()
    now_utc = datetime.now(UTC)

    for order in local_orders:
        order_id = order.order_id

        # Negative IDs sind rein lokale, temporäre Datenbank-IDs.
        # Sie wurden nie erfolgreich an TWS übertragen (da sie sonst eine echte positive TWS-ID hätten).
        if order_id < 0:
            logger.info(
                "Recovery: Temporäre lokale Order-ID gefunden. Wird als nie gesendet behandelt.",
                order_id=order_id,
                trade_group_id=order.trade_group_id,
                status=order.status,
            )
            if order.status in ("Created", "PreSubmitted", "Submitted"):
                groups_to_requeue.add(order.trade_group_id)
            continue

        tws_active = tws_active_orders.get(order_id)
        tws_completed = tws_completed_orders.get(order_id)

        if order.status in ("PreSubmitted", "Submitted"):
            await _recover_submitted_order(
                database_connection=database_connection,
                order=order,
                tws_active=tws_active,
                tws_completed=tws_completed,
                local_orders=local_orders,
                tws_active_orders=tws_active_orders,
                tws_completed_orders=tws_completed_orders,
                interactive_brokers_session=interactive_brokers_session,
                notifier=notifier,
                trigger_settlement_callback=trigger_settlement_callback,
                groups_to_requeue=groups_to_requeue,
                now_utc=now_utc,
                max_retries=max_retries,
            )
        elif order.status == "Created":
            await _recover_created_order(
                database_connection=database_connection,
                order=order,
                tws_active=tws_active,
                groups_to_requeue=groups_to_requeue,
            )
    return groups_to_requeue


async def _handle_unconfirmed_missing_order(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    notifier: TelegramNotifier,
    groups_to_requeue: set[str],
    now_utc: datetime,
    max_retries: int,
) -> None:
    """Behandelt eine als 'Submitted' geführte Order ohne perm_id, die bei TWS fehlt."""
    if not should_requeue_unconfirmed_order(
        order_status=order.status,
        perm_id=order.perm_id,
        transmitted_at=order.transmitted_at,
        now_utc=now_utc,
    ):
        logger.info(
            "Recovery: Unconfirmed order still within grace period; deferring action.",
            order_id=order.order_id,
            symbol=order.symbol,
            transmitted_at=order.transmitted_at,
        )
        return

    if order.retry_count < max_retries:
        logger.warning(
            "Recovery: Unconfirmed order (perm_id=0/NULL) missing in TWS after grace period. Resetting to Created for re-transmission.",
            order_id=order.order_id,
            symbol=order.symbol,
            trade_group_id=order.trade_group_id,
            retry_count=order.retry_count + 1,
        )
        async with transaction(database_connection):
            await database_connection.execute(
                """
                UPDATE orders
                SET status = 'Created', perm_id = NULL, transmitted_at = NULL, retry_count = retry_count + 1
                WHERE order_id = ? AND status = 'Submitted' AND (perm_id IS NULL OR perm_id = 0)
                """,
                (order.order_id,),
            )
        groups_to_requeue.add(order.trade_group_id)
        return

    logger.error(
        "Recovery: Unconfirmed order exceeded max retries. Marking as Error.",
        order_id=order.order_id,
        symbol=order.symbol,
        max_retries=max_retries,
    )
    async with transaction(database_connection):
        await database_connection.execute(
            "UPDATE orders SET status = 'Error' WHERE order_id = ?",
            (order.order_id,),
        )
    await notifier.send_order_failed(
        order_id=order.order_id,
        tws_code=1100,
        reason=(
            f"Unbestätigte Order (perm_id=0) fehlte in TWS und hat das Retry-Limit "
            f"({max_retries}) überschritten."
        ),
        symbol=order.symbol,
        bracket_role=order.bracket_role,
        is_fatal=True,
    )


async def _recover_submitted_order(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    tws_active: Trade | None,
    tws_completed: Trade | None,
    local_orders: list[OrderRow],
    tws_active_orders: dict[int, Trade],
    tws_completed_orders: dict[int, Trade],
    interactive_brokers_session: IB,
    notifier: TelegramNotifier,
    trigger_settlement_callback: Callable[[str, str], Coroutine[Any, Any, None]],
    groups_to_requeue: set[str] | None = None,
    now_utc: datetime | None = None,
    max_retries: int = 3,
) -> None:
    """Gleicht den Zustand einer lokalen Submitted/PreSubmitted Order mit TWS ab."""
    if tws_active:
        await _sync_active_order_status(database_connection, order, tws_active)
        return

    if tws_completed and tws_completed.orderStatus.status == "Filled":
        await _handle_filled_during_downtime(
            database_connection,
            order,
            tws_completed,
            interactive_brokers_session,
            notifier,
            trigger_settlement_callback,
        )
        return

    if order.bracket_role == "ENTRY":
        was_recovered = await _try_recover_indirect_entry_fill(
            database_connection,
            order,
            local_orders,
            tws_active_orders,
            tws_completed_orders,
            interactive_brokers_session,
            notifier,
        )
        if was_recovered:
            return

    if (
        order.status == "Submitted"
        and (order.perm_id is None or order.perm_id == 0)
        and groups_to_requeue is not None
    ):
        await _handle_unconfirmed_missing_order(
            database_connection=database_connection,
            order=order,
            notifier=notifier,
            groups_to_requeue=groups_to_requeue,
            now_utc=now_utc if now_utc is not None else datetime.now(UTC),
            max_retries=max_retries,
        )
        return

    await _cancel_ghost_order(database_connection, order, notifier)


async def _sync_active_order_status(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    tws_active: Trade,
) -> None:
    """Recovery Scenario 1: Updates perm_id and status for orders still active in TWS."""
    order_id = order.order_id
    perm_id = tws_active.order.permId
    tws_status = tws_active.orderStatus.status
    mapped_status = "PreSubmitted" if tws_status == "PreSubmitted" else "Submitted"

    effective_perm_id = perm_id if perm_id and perm_id > 0 else order.perm_id
    if order.perm_id == effective_perm_id and order.status == mapped_status:
        return

    logger.info(
        "Recovery scenario 1: Order active in TWS. Updating perm_id and status.",
        order_id=order_id,
        perm_id=perm_id,
        mapped_status=mapped_status,
    )
    async with transaction(database_connection):
        await database_connection.execute(
            "UPDATE orders SET perm_id = COALESCE(NULLIF(?, 0), perm_id), status = ? WHERE order_id = ?",
            (perm_id, mapped_status, order_id),
        )


async def _handle_filled_during_downtime(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    tws_completed: Trade,
    interactive_brokers_session: IB,
    notifier: TelegramNotifier,
    trigger_settlement_callback: Callable[[str, str], Coroutine[Any, Any, None]],
) -> None:
    """Recovery Scenario 2: Process orders filled in TWS while the application was down."""
    order_id = order.order_id
    logger.info(
        "Recovery scenario 2: Order filled in TWS during downtime. Triggering settlement.",
        order_id=order_id,
    )
    async with transaction(database_connection):
        await database_connection.execute(
            "UPDATE orders SET status = 'Filled' WHERE order_id = ?",
            (order_id,),
        )

    await _save_missing_executions(
        database_connection, order, interactive_brokers_session
    )

    avg_fill_price = (
        tws_completed.orderStatus.avgFillPrice
        if tws_completed and tws_completed.orderStatus
        else None
    )
    price_decimal = parse_positive_decimal(avg_fill_price) or parse_positive_decimal(
        order.target_price
    )
    limit_price_decimal = parse_positive_decimal(order.target_price)

    await notifier.send_order_filled(
        symbol=order.symbol,
        bracket_role=order.bracket_role,
        action=order.action,
        quantity=Decimal(order.quantity),
        execution_price=price_decimal,
        order_type=order.order_type,
        order_id=order_id,
        strategy_name=order.strategy_name or "",
        limit_price=limit_price_decimal,
        sec_type=order.sec_type,
    )

    asyncio.create_task(
        trigger_settlement_callback(order.trade_group_id, order.account_id)
    )


async def _try_recover_indirect_entry_fill(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    local_orders: list[OrderRow],
    tws_active_orders: dict[int, Trade],
    tws_completed_orders: dict[int, Trade],
    interactive_brokers_session: IB,
    notifier: TelegramNotifier,
) -> bool:
    """Recovery Scenario 2b: Recovers entry orders that filled indirectly (active child or portfolio position found)."""
    order_id = order.order_id
    has_active_child = any(
        local_order.parent_id == order_id and local_order.order_id in tws_active_orders
        for local_order in local_orders
    )
    has_position = _has_live_position(
        interactive_brokers_session, order.account_id, order.symbol
    )

    if not (has_active_child or has_position):
        return False

    logger.info(
        "Recovery scenario 2b: Entry order filled (active position or child order found). Setting to Filled.",
        order_id=order_id,
        symbol=order.symbol,
    )
    async with transaction(database_connection):
        await database_connection.execute(
            "UPDATE orders SET status = 'Filled' WHERE order_id = ?",
            (order_id,),
        )

    await _save_missing_executions(
        database_connection, order, interactive_brokers_session
    )

    entry_trade = tws_completed_orders.get(order_id)
    avg_fill_price = (
        entry_trade.orderStatus.avgFillPrice
        if entry_trade and entry_trade.orderStatus
        else None
    )
    price_decimal = parse_positive_decimal(avg_fill_price) or parse_positive_decimal(
        order.target_price
    )
    limit_price_decimal = parse_positive_decimal(order.target_price)

    await notifier.send_order_filled(
        symbol=order.symbol,
        bracket_role=order.bracket_role,
        action=order.action,
        quantity=Decimal(order.quantity),
        execution_price=price_decimal,
        order_type=order.order_type,
        order_id=order_id,
        strategy_name=order.strategy_name or "",
        limit_price=limit_price_decimal,
        sec_type=order.sec_type,
    )
    return True


async def _cancel_ghost_order(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    notifier: TelegramNotifier,
) -> None:
    """Recovery Scenario 3: Cancels ghost orders (Submitted in DB, but nowhere in TWS)."""
    order_id = order.order_id
    logger.warning(
        "Recovery scenario 3: Ghost Order detected (Submitted in DB, not in TWS). Cancelling.",
        order_id=order_id,
    )
    async with transaction(database_connection):
        await database_connection.execute(
            "UPDATE orders SET status = 'Cancelled' WHERE order_id = ?",
            (order_id,),
        )
    message = build_tree_message(
        title="GHOST ORDER RECOVERED",
        context=order.symbol,
        emoji="⚠️",
        rows=[
            ("Order-ID", f"<code>{order_id}</code>"),
            ("Rolle", f"<code>{order.bracket_role}</code>"),
            (
                "Status",
                "In DB als 'Submitted', nicht in TWS gefunden. Auf 'Cancelled' gesetzt.",
            ),
        ],
    )
    await notifier.send_message(message)


async def _recover_created_order(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    tws_active: Trade | None,
    groups_to_requeue: set[str],
) -> None:
    """Gleicht den Zustand einer lokalen Created Order mit TWS ab."""
    order_id = order.order_id
    if tws_active:
        perm_id = tws_active.order.permId
        tws_status = tws_active.orderStatus.status
        mapped_status = "PreSubmitted" if tws_status == "PreSubmitted" else "Submitted"

        logger.info(
            "Recovery scenario 4: Mid-crash detected (Created in DB, active in TWS).",
            order_id=order_id,
            perm_id=perm_id,
            mapped_status=mapped_status,
        )
        async with transaction(database_connection):
            await database_connection.execute(
                "UPDATE orders SET status = ?, perm_id = COALESCE(NULLIF(?, 0), perm_id) WHERE order_id = ?",
                (mapped_status, perm_id, order_id),
            )

    else:
        logger.info(
            "Recovery scenario 5: Order never sent. Re-queueing trade group.",
            order_id=order_id,
            trade_group_id=order.trade_group_id,
        )
        groups_to_requeue.add(order.trade_group_id)


def _has_live_position(interactive_brokers: IB, account_id: str, symbol: str) -> bool:
    """Prüft, ob für das Symbol eine offene Position im Depot vorhanden ist.

    Unterstützt sowohl Standard-Aktien (symbol) als auch Futures, bei denen
    IBKR das Root-Symbol (z. B. MNQ) und das Kontrakt-Symbol (z. B. MNQU6) trennt.
    """
    target_symbol = normalize_symbol(symbol)
    for position in interactive_brokers.positions():
        if position.account != account_id:
            continue
        raw_symbol = getattr(position.contract, "symbol", "")
        contract_symbol = (
            normalize_symbol(raw_symbol) if isinstance(raw_symbol, str) else ""
        )
        raw_local_symbol = getattr(position.contract, "localSymbol", "")
        contract_local_symbol = (
            normalize_symbol(raw_local_symbol)
            if isinstance(raw_local_symbol, str)
            else ""
        )
        if (
            target_symbol in (contract_symbol, contract_local_symbol)
            or symbols_match(
                contract_symbol,
                target_symbol,
                local_symbol_a=contract_local_symbol,
            )
        ) and abs(position.position) > 0:
            return True
    return False


async def _save_missing_executions(
    database_connection: aiosqlite.Connection,
    order: OrderRow,
    interactive_brokers: IB,
) -> None:
    """Sucht nach Fills der Order in TWS und speichert sie in der executions-Tabelle."""
    order_id = order.order_id

    # Invariante: Verwaiste Child-Orders (SL, TP, EXIT) dürfen keine Fills verbuchen, wenn der Entry storniert ist
    if order.bracket_role in ("SL", "TP", "EXIT"):
        async with database_connection.execute(
            "SELECT status FROM orders WHERE trade_group_id = ? AND bracket_role = 'ENTRY' LIMIT 1",
            (order.trade_group_id,),
        ) as cursor:
            entry_row = await cursor.fetchone()
        if not entry_row or entry_row["status"] == "Cancelled":
            logger.warning(
                "Skipping execution recovery for orphan child order: Entry order is cancelled or missing",
                order_id=order_id,
                trade_group_id=order.trade_group_id,
                entry_status=entry_row["status"] if entry_row else None,
            )
            return

    found_fills = [
        fill
        for fill in interactive_brokers.fills()
        if fill.execution.orderId == order_id
    ]

    if found_fills:
        for fill in found_fills:
            exec_id = fill.execution.execId
            price = Decimal(str(fill.execution.price))
            qty = Decimal(str(fill.execution.shares))
            currency = fill.contract.currency
            executed_at = fill.execution.time
            commission = Decimal("0.0")
            if hasattr(fill, "commissionReport") and fill.commissionReport:
                commission = Decimal(str(fill.commissionReport.commission))

            try:
                async with transaction(database_connection):
                    await database_connection.execute(
                        """
                        INSERT OR IGNORE INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            exec_id,
                            order_id,
                            str(price),
                            str(qty),
                            str(commission),
                            currency,
                            executed_at,
                        ),
                    )
            except Exception as exception:
                logger.error(
                    "Error saving late execution detail",
                    exec_id=exec_id,
                    error=str(exception),
                )
    else:
        # Fallback-Ausführung anlegen, um PnL-Berechnung im Settlement abzusichern
        logger.warning(
            "No TWS execution details found for reconstructed order. Using fallback.",
            order_id=order_id,
        )
        fallback_execution_id = f"RECOVERED_{order_id}"
        try:
            async with transaction(database_connection):
                await database_connection.execute(
                    """
                    INSERT OR IGNORE INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
                    VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
                    """,
                    (
                        fallback_execution_id,
                        order_id,
                        str(order.target_price or Decimal("0.0")),
                        str(order.quantity),
                        "0.0",
                        "USD",
                    ),
                )
        except Exception as exception:
            logger.error(
                "Error saving fallback execution",
                order_id=order_id,
                error=str(exception),
            )


async def reconcile_broker_positions(
    database_connection: aiosqlite.Connection,
    interactive_brokers_session: IB,
    notifier: TelegramNotifier,
    trigger_settlement_callback: (
        Callable[[str, str], Coroutine[Any, Any, None]] | None
    ) = None,
) -> None:
    """
    Gleicht Live-Positionen vom IBKR Broker mit der lokalen SQLite-Datenbank in beide Richtungen ab.

    1. delta_qty > 0 (Broker > DB): Unassigned-Positionen werden als synthetische Entry-Orders erfasst.
    2. delta_qty < 0 (DB > Broker): Bei extern geschlossenen Positionen (z. B. manuell im Broker)
       werden verwaiste Child-Orders (SL, TP, EXIT) sofort storniert (Short-Schutz), eine
       synthetische Exit-Order zur Abrechnung verbucht und ein Benachrichtigungs-Alarm versendet.
    """
    raw_positions = interactive_brokers_session.positions()
    positions = list(raw_positions) if hasattr(raw_positions, "__iter__") else []
    if not positions:
        return

    # Netto-Ausführungen offener Trades in der DB berechnen (SUM(BUY) - SUM(SELL))
    # Isoliert auf Trade-Gruppen-Ebene: Verwaiste Executions von Trade-Gruppen mit storniertem Entry werden ignoriert.
    db_positions: dict[str, Decimal] = {}
    query = """
        SELECT
            o.symbol,
            o.action,
            e.qty,
            EXISTS (
                SELECT 1 FROM orders o_entry
                WHERE o_entry.trade_group_id = o.trade_group_id
                  AND o_entry.bracket_role = 'ENTRY'
                  AND o_entry.status = 'Cancelled'
            ) AS is_entry_cancelled
        FROM executions e
        JOIN orders o ON e.order_id = o.order_id
        LEFT JOIN trades_settlement ts ON o.account_id = ts.account_id AND o.trade_group_id = ts.trade_group_id
        WHERE ts.trade_group_id IS NULL
    """
    async with database_connection.execute(query) as cursor:
        async for row in cursor:
            if row[3] == 1:
                continue
            symbol = normalize_symbol(str(row[0]))
            action = str(row[1]).strip().upper()
            execution_qty = (
                Decimal(str(row[2])) if row[2] is not None else Decimal("0.0")
            )
            signed_qty = execution_qty if action == "BUY" else -execution_qty
            db_positions[symbol] = db_positions.get(symbol, Decimal("0.0")) + signed_qty

    broker_positions_map: dict[str, tuple[Decimal, Any]] = {}
    for pos in positions:
        broker_qty = Decimal(str(pos.position))

        raw_sec_type = getattr(pos.contract, "secType", None)
        sec_type = (
            raw_sec_type.strip().upper()
            if isinstance(raw_sec_type, str) and raw_sec_type.strip()
            else "STK"
        )

        raw_exchange = getattr(pos.contract, "exchange", None)
        exchange = normalize_routing_exchange(sec_type, raw_exchange)

        raw_local_symbol = getattr(pos.contract, "localSymbol", None)
        local_symbol = (
            normalize_symbol(raw_local_symbol)
            if isinstance(raw_local_symbol, str)
            else ""
        )
        raw_symbol = getattr(pos.contract, "symbol", "")
        root_symbol = (
            normalize_symbol(raw_symbol) if isinstance(raw_symbol, str) else ""
        )

        if sec_type == "FUT" and local_symbol:
            if local_symbol in db_positions:
                symbol = local_symbol
            elif root_symbol in db_positions:
                symbol = root_symbol
            else:
                matching_db_symbol = next(
                    (
                        s
                        for s in db_positions
                        if symbols_match(root_symbol, s, local_symbol_a=local_symbol)
                    ),
                    None,
                )
                symbol = matching_db_symbol if matching_db_symbol else local_symbol
        else:
            symbol = root_symbol

        broker_positions_map[symbol] = (broker_qty, pos)

        if broker_qty <= Decimal("0.0"):
            continue

        account_id = pos.account
        raw_avg_cost = Decimal(str(pos.avgCost)).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_UP
        )
        multiplier = get_contract_multiplier(symbol, sec_type=sec_type)
        if sec_type == "FUT" and multiplier > Decimal("0.0"):
            avg_cost = (raw_avg_cost / multiplier).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP
            )
        else:
            avg_cost = raw_avg_cost

        db_net_qty = db_positions.get(symbol, Decimal("0.0"))

        if db_net_qty < Decimal("0.0"):
            logger.critical(
                "Corrupt negative net quantity detected in DB for position. "
                "Refusing automatic recovery to prevent erroneous buying.",
                symbol=symbol,
                sec_type=sec_type,
                db_net_qty=float(db_net_qty),
                broker_qty=float(broker_qty),
            )
            continue

        delta_qty = broker_qty - db_net_qty

        if delta_qty > Decimal("0.0"):
            logger.debug(
                "Unassigned broker position discrepancy detected. Recovering to DB.",
                symbol=symbol,
                sec_type=sec_type,
                exchange=exchange,
                broker_qty=float(broker_qty),
                db_net_qty=float(db_net_qty),
                delta_qty=float(delta_qty),
                avg_cost=float(avg_cost),
            )

            # Nächste freie negative Sequenz-ID ermitteln
            temp_id = await _get_next_recovery_temp_id(database_connection)
            trade_group_id = f"UNASSIGNED_{symbol}_{account_id}"
            now_iso = datetime.now(UTC).isoformat()

            async with transaction(database_connection):
                await database_connection.execute(
                    """
                    INSERT INTO orders (
                        order_id, perm_id, parent_id, trade_group_id, account_id,
                        bracket_role, symbol, sec_type, exchange, action, quantity,
                        order_type, target_price, tif, strategy_name, status, transmitted_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        temp_id,
                        None,
                        None,
                        trade_group_id,
                        account_id,
                        "ENTRY",
                        symbol,
                        sec_type,
                        exchange,
                        "BUY",
                        int(delta_qty),
                        "MKT",
                        str(avg_cost),
                        "GTC",
                        None,
                        "Filled",
                        now_iso,
                    ),
                )

                exec_id = f"RECOVERED_POS_{symbol}_{abs(temp_id)}"
                currency_str = (
                    pos.contract.currency
                    if hasattr(pos.contract, "currency") and pos.contract.currency
                    else "USD"
                )
                await database_connection.execute(
                    """
                    INSERT OR IGNORE INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        exec_id,
                        temp_id,
                        str(avg_cost),
                        str(delta_qty),
                        "0.0",
                        currency_str,
                        now_iso,
                    ),
                )

            unassigned_coro = notifier.send_unassigned_position_recovered(
                symbol=symbol,
                quantity=delta_qty,
                avg_cost=avg_cost,
                account_id=account_id,
            )
            if asyncio.iscoroutine(unassigned_coro) or hasattr(
                unassigned_coro, "__await__"
            ):
                await unassigned_coro

    # --- ZWEI-WEGE-RECONCILIATION: delta_qty < 0 (DB > Broker) ---
    for db_symbol, db_net_qty in db_positions.items():
        if db_net_qty <= Decimal("0.0"):
            continue

        broker_entry = broker_positions_map.get(db_symbol)
        broker_qty = broker_entry[0] if broker_entry else Decimal("0.0")
        deficit_qty = db_net_qty - broker_qty

        if deficit_qty > Decimal("0.0"):
            logger.warning(
                "Broker position deficit detected (position closed externally). Recovering to DB.",
                symbol=db_symbol,
                db_net_qty=float(db_net_qty),
                broker_qty=float(broker_qty),
                deficit_qty=float(deficit_qty),
            )

            # 1. Alle offenen Child-Orders (SL, TP, EXIT) für dieses Symbol stornieren (Short-Schutz)
            query_active = """
                SELECT order_id, perm_id, trade_group_id, account_id, bracket_role, status
                FROM orders
                WHERE symbol = ? AND status IN ('Submitted', 'PreSubmitted', 'Created')
            """
            cancelled_child_count = 0
            async with database_connection.execute(
                query_active, (db_symbol,)
            ) as cursor:
                active_orders = await cursor.fetchall()

            for order_row in active_orders:
                o_id = order_row["order_id"]
                role = order_row["bracket_role"]
                t_group = order_row["trade_group_id"]
                o_status = order_row["status"]

                if role in ("SL", "TP", "EXIT"):
                    if o_id > 0 and o_status in ("Submitted", "PreSubmitted"):
                        try:
                            ib_order = Order(orderId=o_id)
                            cancel_result = interactive_brokers_session.cancelOrder(
                                ib_order
                            )
                            if inspect.isawaitable(cancel_result):
                                await cancel_result
                            logger.info(
                                "Cancelled orphaned child order at TWS",
                                order_id=o_id,
                                symbol=db_symbol,
                                trade_group_id=t_group,
                            )
                        except Exception as cancel_err:
                            logger.warning(
                                "Error cancelling orphaned child order at TWS",
                                order_id=o_id,
                                error=str(cancel_err),
                            )

                    async with transaction(database_connection):
                        await database_connection.execute(
                            "UPDATE orders SET status = 'Cancelled' WHERE order_id = ?",
                            (o_id,),
                        )
                    cancelled_child_count += 1

            # 2. Nicht-abgewickelte ENTRY-Orders für dieses Symbol ermitteln
            query_entries = """
                SELECT o.order_id, o.trade_group_id, o.account_id, o.quantity, o.strategy_name, o.sec_type, o.exchange, o.action,
                       COALESCE((SELECT e.price FROM executions e WHERE e.order_id = o.order_id LIMIT 1), o.target_price) as entry_price
                FROM orders o
                LEFT JOIN trades_settlement ts ON o.account_id = ts.account_id AND o.trade_group_id = ts.trade_group_id
                WHERE o.symbol = ? AND o.bracket_role = 'ENTRY' AND o.status = 'Filled' AND ts.trade_group_id IS NULL
                ORDER BY o.order_id ASC
            """
            remaining_deficit = deficit_qty
            async with database_connection.execute(
                query_entries, (db_symbol,)
            ) as cursor:
                unsettled_entries = await cursor.fetchall()

            for entry_match in unsettled_entries:
                if remaining_deficit <= Decimal("0.0"):
                    break

                e_group = entry_match["trade_group_id"]
                e_account = entry_match["account_id"]
                e_qty = Decimal(str(entry_match["quantity"]))
                e_sec_type = entry_match["sec_type"]
                e_exchange = entry_match["exchange"]
                e_action = entry_match["action"]
                raw_e_price = entry_match["entry_price"]
                fallback_entry_price = (
                    Decimal(str(raw_e_price))
                    if raw_e_price is not None
                    else Decimal("0.0")
                )
                strategy_name = entry_match["strategy_name"]

                close_qty = min(remaining_deficit, e_qty)
                remaining_deficit -= close_qty

                exit_price = await _resolve_external_exit_price(
                    interactive_brokers_session,
                    db_symbol,
                    fallback_price=fallback_entry_price,
                )

                temp_id = await _get_next_recovery_temp_id(database_connection)
                now_iso = datetime.now(UTC).isoformat()
                exit_action = "SELL" if e_action == "BUY" else "BUY"

                async with transaction(database_connection):
                    await database_connection.execute(
                        """
                        INSERT INTO orders (
                            order_id, perm_id, parent_id, trade_group_id, account_id,
                            bracket_role, symbol, sec_type, exchange, action, quantity,
                            order_type, target_price, tif, strategy_name, status, transmitted_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            temp_id,
                            None,
                            entry_match["order_id"],
                            e_group,
                            e_account,
                            "EXIT",
                            db_symbol,
                            e_sec_type,
                            e_exchange,
                            exit_action,
                            int(close_qty),
                            "MKT",
                            str(exit_price),
                            "GTC",
                            strategy_name,
                            "Filled",
                            now_iso,
                        ),
                    )

                    exec_id = f"RECOVERED_EXIT_{db_symbol}_{abs(temp_id)}"
                    await database_connection.execute(
                        """
                        INSERT OR IGNORE INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            exec_id,
                            temp_id,
                            str(exit_price),
                            str(close_qty),
                            "0.0",
                            "USD",
                            now_iso,
                        ),
                    )

                if trigger_settlement_callback is not None:
                    try:
                        await trigger_settlement_callback(e_group, e_account)
                    except Exception as settl_err:
                        logger.error(
                            "Error triggering settlement for recovered external position close",
                            trade_group_id=e_group,
                            error=str(settl_err),
                        )

                alert_coro = notifier.send_external_liquidation_alert(
                    symbol=db_symbol,
                    quantity=close_qty,
                    trade_group_id=e_group,
                    account_id=e_account,
                    cancelled_child_orders_count=cancelled_child_count,
                    strategy_name=strategy_name,
                )
                if asyncio.iscoroutine(alert_coro) or hasattr(alert_coro, "__await__"):
                    await alert_coro


async def _resolve_external_exit_price(
    interactive_brokers_session: IB,
    symbol: str,
    fallback_price: Decimal,
) -> Decimal:
    """Ermittelt den Ausführungspreis für eine extern geschlossene Position aus Fills."""
    try:
        norm_sym = normalize_symbol(symbol)
        fills_fn = getattr(interactive_brokers_session, "fills", None)
        fills = fills_fn() if callable(fills_fn) else []
        recent_fills = [
            fill
            for fill in fills
            if (
                normalize_symbol(getattr(fill.contract, "symbol", "")) == norm_sym
                or normalize_symbol(getattr(fill.contract, "localSymbol", ""))
                == norm_sym
                or symbols_match(
                    getattr(fill.contract, "symbol", ""),
                    norm_sym,
                    local_symbol_a=getattr(fill.contract, "localSymbol", ""),
                )
            )
            and getattr(fill.execution, "side", "").upper() in ("SLD", "BOT")
        ]
        if recent_fills:
            latest_fill = recent_fills[-1]
            return Decimal(str(latest_fill.execution.price))
    except Exception as fill_err:
        logger.warning(
            "Could not resolve external exit price from fills. Using fallback.",
            symbol=symbol,
            error=str(fill_err),
        )
    return fallback_price


async def _get_next_recovery_temp_id(database_connection: aiosqlite.Connection) -> int:
    """Ermittelt die nächste freie negative Sequenz-ID für synthetische Recovery-Orders."""
    query = "SELECT MIN(order_id) FROM orders WHERE order_id < 0"
    async with database_connection.execute(query) as cursor:
        row = await cursor.fetchone()
        if row and row[0] is not None and row[0] < 0:
            return int(row[0]) - 1
        return -1
