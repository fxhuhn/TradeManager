"""
Abwicklung (Settlement) von geschlossenen Trades.

Berechnet nach der Schließung eines Trades (ENTRY und EXIT vollzogen)
das PnL und die Slippage hochpräzise und speichert die Ergebnisse in der Datenbank.

Siehe Datenfluss- und Architekturzusammenhang in app.core.models.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal

import aiosqlite
import structlog

from app.core.db import transaction
from app.services.notifier import TelegramNotifier, build_tree_message
from app.trading.order_builder import get_contract_multiplier

logger = structlog.get_logger()

# In-Memory-Verzeichnis zur Vermeidung paralleler Settlement-Berechnungen
SETTLEMENT_LOCKS: dict[str, asyncio.Lock] = {}
SETTLEMENT_LOCKS_LOCK = asyncio.Lock()


async def trigger_settlement(
    database_connection_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    trade_group_id: str,
    account_id: str,
    notifier: TelegramNotifier,
) -> None:
    """
    Orchestriert das Settlement einer bestimmten Trade-Gruppe.

    Lädt die Ausführungsdaten aus der Datenbank, delegiert die Berechnung
    an den Functional Core (calculate_settlement) und persistiert die Ergebnisse.
    """
    lock = await get_settlement_lock(trade_group_id)

    async with lock:
        db = await database_connection_factory()
        try:
            await settle_trade_group(db, trade_group_id, account_id, notifier)
        except Exception as exception:
            logger.error(
                "Severe error in settlement process",
                trade_group_id=trade_group_id,
                error=str(exception),
            )
        finally:
            await db.close()

    await cleanup_settlement_lock(trade_group_id)


async def settle_trade_group(
    db: aiosqlite.Connection,
    trade_group_id: str,
    account_id: str,
    notifier: TelegramNotifier | None = None,
) -> bool:
    """Berechnet und persistiert das Settlement für eine bestimmte Trade-Gruppe."""
    if await _has_existing_settlement(db, account_id, trade_group_id):
        logger.info(
            "Settlement for trade group already exists. Aborting.",
            trade_group_id=trade_group_id,
        )
        return False

    settlement_input = await _fetch_settlement_data(db, trade_group_id)
    if not settlement_input:
        return False

    calculation_outputs = calculate_settlement(settlement_input)

    logger.info(
        "Settlement calculation completed",
        trade_group_id=trade_group_id,
        entry_vwap=float(calculation_outputs.avg_entry_price),
        exit_vwap=float(calculation_outputs.avg_exit_price),
        slippage=float(calculation_outputs.price_diff_slippage),
        commissions=float(settlement_input.total_commissions),
        net_pnl=float(calculation_outputs.net_profit_loss),
    )

    await _save_settlement(
        db,
        account_id,
        trade_group_id,
        calculation_outputs,
        settlement_input.total_commissions,
    )

    if notifier and notifier.is_active:
        await _send_settlement_notification(
            notifier,
            trade_group_id,
            settlement_input.entry_action,
            settlement_input.entry_target_price,
            calculation_outputs,
            settlement_input.total_commissions,
            entry_sec_type=settlement_input.entry_sec_type,
            symbol=settlement_input.symbol,
        )

    return True


async def _has_existing_settlement(
    db: aiosqlite.Connection, account_id: str, trade_group_id: str
) -> bool:
    """Prüft, ob für die Kombination Account/Gruppe bereits gerechnet wurde."""
    query = """
        SELECT trade_group_id
        FROM trades_settlement
        WHERE account_id = ? AND trade_group_id = ?
    """
    async with db.execute(query, (account_id, trade_group_id)) as cursor:
        row = await cursor.fetchone()
        return row is not None


async def _fetch_settlement_data(
    db: aiosqlite.Connection, trade_group_id: str
) -> SettlementInput | None:
    """Lädt Executions und Target-Preise für die Trade-Gruppe aus der DB."""
    query = """
        SELECT e.qty, e.price, COALESCE(e.commission, 0.0) as commission,
               o.bracket_role, o.action, o.target_price, o.sec_type, o.symbol
        FROM executions e
        JOIN orders o ON e.order_id = o.order_id
        WHERE o.trade_group_id = ?
    """

    entry_executions: list[ExecutionTuple] = []
    exit_executions: list[ExecutionTuple] = []
    total_commissions = Decimal("0.0")
    entry_target_price: Decimal | None = None
    entry_action = "BUY"
    entry_sec_type = "STK"
    entry_symbol = ""

    async with db.execute(query, (trade_group_id,)) as cursor:
        async for row in cursor:
            role = row["bracket_role"]
            quantity = Decimal(str(row["qty"]))
            price = Decimal(str(row["price"]))
            commission = (
                Decimal(str(row["commission"]))
                if row["commission"] is not None
                else Decimal("0.0")
            )

            total_commissions += commission

            if role == "ENTRY":
                parsed_target: Decimal | None = None
                if row["target_price"] is not None:
                    pt = Decimal(str(row["target_price"]))
                    if pt > Decimal("0.0"):
                        parsed_target = pt

                entry_executions.append(
                    ExecutionTuple(
                        quantity=quantity,
                        price=price,
                        target_price=parsed_target,
                    )
                )
                entry_action = row["action"]
                if "sec_type" in row.keys() and row["sec_type"]:
                    entry_sec_type = str(row["sec_type"])
                if "symbol" in row.keys() and row["symbol"]:
                    entry_symbol = str(row["symbol"])
            elif role in ("SL", "TP", "EXIT"):
                exit_executions.append(ExecutionTuple(quantity=quantity, price=price))
                if not entry_symbol and "symbol" in row.keys() and row["symbol"]:
                    entry_symbol = str(row["symbol"])

    if not entry_executions:
        logger.warning(
            "No ENTRY executions found for settlement",
            trade_group_id=trade_group_id,
        )
        return None
    if not exit_executions:
        logger.warning(
            "No EXIT executions found for settlement (trade might still be open)",
            trade_group_id=trade_group_id,
        )
        return None

    # Volumen-gewichteter Target-Preis über alle Entry-Legs mit Limit
    weighted_target_sum = sum(
        (
            e.quantity * e.target_price
            for e in entry_executions
            if e.target_price is not None and e.target_price > Decimal("0.0")
        ),
        Decimal("0.0"),
    )
    weighted_target_qty = sum(
        (
            e.quantity
            for e in entry_executions
            if e.target_price is not None and e.target_price > Decimal("0.0")
        ),
        Decimal("0.0"),
    )
    entry_target_price = (
        (weighted_target_sum / weighted_target_qty)
        if weighted_target_qty > Decimal("0.0")
        else None
    )

    multiplier = get_contract_multiplier(entry_symbol, sec_type=entry_sec_type)

    return SettlementInput(
        entry_executions=entry_executions,
        exit_executions=exit_executions,
        entry_target_price=entry_target_price,
        entry_action=entry_action,
        total_commissions=total_commissions,
        entry_sec_type=entry_sec_type,
        symbol=entry_symbol,
        multiplier=multiplier,
    )


async def _save_settlement(
    db: aiosqlite.Connection,
    account_id: str,
    trade_group_id: str,
    outputs: SettlementOutput,
    total_commissions: Decimal,
) -> None:
    """Schreibt die Ergebnisse des Settlements atomar in die Datenbank."""
    async with transaction(db):
        await db.execute(
            """
            INSERT INTO trades_settlement (
                account_id, trade_group_id, avg_entry_price, avg_exit_price,
                price_diff_slippage, total_commissions, net_pnl
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                account_id,
                trade_group_id,
                str(outputs.avg_entry_price),
                str(outputs.avg_exit_price),
                str(outputs.price_diff_slippage),
                str(total_commissions),
                str(outputs.net_profit_loss),
            ),
        )
    logger.info("Settlement successfully recorded", trade_group_id=trade_group_id)


async def _send_settlement_notification(
    notifier: TelegramNotifier,
    trade_group_id: str,
    entry_action: str,
    entry_target_price: Decimal | None,
    outputs: SettlementOutput,
    total_commissions: Decimal,
    entry_sec_type: str = "STK",
    symbol: str = "",
) -> None:
    """Sends a Telegram notification about the successful trade settlement."""
    profit_loss_emoji = (
        "🟢 Profit" if outputs.net_profit_loss >= Decimal("0.0") else "🔴 Loss"
    )
    is_valid_target = (
        entry_target_price is not None
        and entry_target_price > Decimal("0.0")
        and entry_sec_type != "FUT"
        and outputs.avg_entry_price > Decimal("0.0")
        and (
            abs(outputs.avg_entry_price - entry_target_price) / entry_target_price
            <= Decimal("3.0")
        )
    )

    if is_valid_target and entry_target_price is not None:
        target_str = f"{entry_target_price:.2f}"
        if outputs.price_diff_slippage > Decimal("0.0"):
            pct = (outputs.price_diff_slippage / outputs.avg_entry_price) * Decimal(
                "100"
            )
            slippage_str = f"+{outputs.price_diff_slippage:.2f} ({pct:.2f}% Vorteil)"
        elif outputs.price_diff_slippage < Decimal("0.0"):
            pct = (
                abs(outputs.price_diff_slippage) / outputs.avg_entry_price
            ) * Decimal("100")
            slippage_str = (
                f"-{abs(outputs.price_diff_slippage):.2f} ({pct:.2f}% Nachteil)"
            )
        else:
            slippage_str = "0.00"
    else:
        target_str = (
            "N/A"
            if entry_sec_type == "FUT"
            else (f"{entry_target_price:.2f}" if entry_target_price else "N/A")
        )
        slippage_str = "N/A"

    symbol_text = (
        f"<code>{symbol}</code> ({entry_action})"
        if symbol
        else f"<code>{entry_action}</code> Position"
    )
    message = build_tree_message(
        title="TRADE SETTLEMENT",
        context=trade_group_id,
        emoji="✅",
        rows=[
            ("Symbol", symbol_text),
            (
                "Entry",
                f"<code>{outputs.avg_entry_price:.2f}</code> (Target: {target_str})",
            ),
            ("Exit", f"<code>{outputs.avg_exit_price:.2f}</code>"),
            ("Slippage", f"<code>{slippage_str}</code>"),
            ("Gebühren", f"<code>{total_commissions:.2f} USD</code>"),
            (
                "Netto-PnL",
                f"<b>{outputs.net_profit_loss:+.2f} USD</b> ({profit_loss_emoji})",
            ),
        ],
    )
    await notifier.send_message(message)


async def get_settlement_lock(trade_group_id: str) -> asyncio.Lock:
    """Holt oder erzeugt ein asyncio.Lock für eine bestimmte Trade-Gruppe."""
    async with SETTLEMENT_LOCKS_LOCK:
        if trade_group_id not in SETTLEMENT_LOCKS:
            SETTLEMENT_LOCKS[trade_group_id] = asyncio.Lock()
        return SETTLEMENT_LOCKS[trade_group_id]


async def cleanup_settlement_lock(trade_group_id: str) -> None:
    """Entfernt das Lock aus dem Speicher zur Bereinigung."""
    async with SETTLEMENT_LOCKS_LOCK:
        SETTLEMENT_LOCKS.pop(trade_group_id, None)


@dataclass(frozen=True)
class ExecutionTuple:
    """Repräsentiert ein Ausführungs-Leg mit Stückzahl, Preis und optionalem Target-Preis (Functional Core)."""

    quantity: Decimal
    price: Decimal
    target_price: Decimal | None = None


@dataclass(frozen=True)
class SettlementInput:
    """Kapselt die Eingabedaten für die reine Settlement-Berechnung (Functional Core)."""

    entry_executions: list[ExecutionTuple]
    exit_executions: list[ExecutionTuple]
    entry_target_price: Decimal | None
    entry_action: str
    total_commissions: Decimal
    entry_sec_type: str = "STK"
    symbol: str = ""
    multiplier: Decimal = Decimal("1.0")


@dataclass(frozen=True)
class SettlementOutput:
    """Kapselt das Ergebnis der reinen Settlement-Berechnung (Functional Core)."""

    avg_entry_price: Decimal
    avg_exit_price: Decimal
    price_diff_slippage: Decimal
    net_profit_loss: Decimal


def calculate_settlement(inputs: SettlementInput) -> SettlementOutput:
    """
    Führt die mathematische Settlement-Berechnung (VWAP, Slippage, PnL) durch.

    Diese Funktion ist pure: Sie enthält keinerlei Seiteneffekte (Datenbank, I/O, etc.).
    """
    entry_sum_quantity = sum(
        (execution.quantity for execution in inputs.entry_executions), Decimal("0.0")
    )
    entry_sum_value = sum(
        (execution.quantity * execution.price for execution in inputs.entry_executions),
        Decimal("0.0"),
    )
    avg_entry_price = (
        entry_sum_value / entry_sum_quantity
        if entry_sum_quantity > Decimal("0.0")
        else Decimal("0.0")
    )

    exit_sum_quantity = sum(
        (execution.quantity for execution in inputs.exit_executions), Decimal("0.0")
    )
    exit_sum_value = sum(
        (execution.quantity * execution.price for execution in inputs.exit_executions),
        Decimal("0.0"),
    )
    avg_exit_price = (
        exit_sum_value / exit_sum_quantity
        if exit_sum_quantity > Decimal("0.0")
        else Decimal("0.0")
    )

    # Slippage-Berechnung
    if inputs.entry_sec_type == "FUT":
        price_diff_slippage = Decimal("0.0")
    else:
        # Prüfe, ob Executions individuelle Target-Preise besitzen
        has_tuple_targets = any(
            e.target_price is not None and e.target_price > Decimal("0.0")
            for e in inputs.entry_executions
        )
        if has_tuple_targets:
            # Berechne volumen-gewichtete Slippage ausschließlich über die Legs mit Target-Preis
            target_legs_qty = sum(
                (
                    e.quantity
                    for e in inputs.entry_executions
                    if e.target_price is not None and e.target_price > Decimal("0.0")
                ),
                Decimal("0.0"),
            )
            if target_legs_qty > Decimal("0.0"):
                if inputs.entry_action == "BUY":
                    weighted_slip_sum = sum(
                        (
                            (e.target_price - e.price) * e.quantity
                            for e in inputs.entry_executions
                            if e.target_price is not None
                            and e.target_price > Decimal("0.0")
                        ),
                        Decimal("0.0"),
                    )
                else:
                    weighted_slip_sum = sum(
                        (
                            (e.price - e.target_price) * e.quantity
                            for e in inputs.entry_executions
                            if e.target_price is not None
                            and e.target_price > Decimal("0.0")
                        ),
                        Decimal("0.0"),
                    )
                price_diff_slippage = weighted_slip_sum / target_legs_qty
            else:
                price_diff_slippage = Decimal("0.0")
        elif (
            inputs.entry_target_price is not None
            and inputs.entry_target_price > Decimal("0.0")
        ):
            if inputs.entry_action == "BUY":
                price_diff_slippage = inputs.entry_target_price - avg_entry_price
            else:
                price_diff_slippage = avg_entry_price - inputs.entry_target_price
        else:
            price_diff_slippage = Decimal("0.0")

    direction = Decimal("1") if inputs.entry_action == "BUY" else Decimal("-1")

    gross_profit_loss = (
        direction
        * (avg_exit_price - avg_entry_price)
        * entry_sum_quantity
        * inputs.multiplier
    )
    net_profit_loss = gross_profit_loss - inputs.total_commissions

    return SettlementOutput(
        avg_entry_price=avg_entry_price,
        avg_exit_price=avg_exit_price,
        price_diff_slippage=price_diff_slippage,
        net_profit_loss=net_profit_loss,
    )
