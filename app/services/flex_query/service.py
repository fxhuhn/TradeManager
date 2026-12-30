"""
Service zur Orchestrierung des Abgleichs (Reconciliation) von IBKR Flex Statements
mit der lokalen Transaktions- und Positionsdatenbank.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING

from app.core.db import transaction
from app.services.flex_query.matcher import (
    ExistingExecutionFingerprint,
    FlexTradeReconciliationAction,
    HistoricalTradeContext,
    match_flex_statement,
    match_flex_trades,
)
from app.services.flex_query.models import FlexTradeRecord
from app.services.flex_query.parser import (
    parse_flex_statement,
    parse_ibkr_date,
)
from app.trading.order_builder import (
    normalize_routing_exchange,
    normalize_symbol,
)
from app.trading.settlement import settle_trade_group

if TYPE_CHECKING:
    import aiosqlite
    from ib_async import IB

    from app.core.config import FlexQueryConfig
    from app.core.models import CashLedgerRow
    from app.services.flex_query.client import FlexWebServiceClient
    from app.services.notifier import TelegramNotifier

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ReconciliationReport:
    """Zusammenfassung des Flex-Query-Reconciliation-Laufs."""

    account_id: str
    from_date: str
    to_date: str
    total_parsed: int
    inserted_count: int
    skipped_duplicate_count: int
    allocated_to_trades_count: int
    account_level_count: int
    total_trade_adjustments_base: Decimal
    total_account_expenses_base: Decimal
    reconciled_trades_count: int = 0
    settled_trades_count: int = 0


class FlexReconciliationService:
    """Imperative Shell: Verbindet SQLite DB, Web Client, Parser und Matcher."""

    def __init__(
        self,
        db: aiosqlite.Connection,
        config: FlexQueryConfig,
        client: FlexWebServiceClient | None = None,
        notifier: TelegramNotifier | None = None,
        interactive_brokers_session: IB | None = None,
    ) -> None:
        self._db = db
        self._config = config
        self._client = client
        self._notifier = notifier
        self._ib = interactive_brokers_session

    async def fetch_historical_trades(self) -> tuple[HistoricalTradeContext, ...]:
        """Lädt alle bekannten Trade-Gruppen aus der Datenbank zur Zuordnung.

        Sucht nach ENTRY-Orders und aggregiert das minimale Ausführungsdatum (Entry)
        sowie das optionale Settlement-Datum (Exit).
        """
        query = """
            SELECT
                o.account_id,
                o.trade_group_id,
                COALESCE(MAX(CASE WHEN o.bracket_role = 'ENTRY' THEN o.symbol ELSE NULL END), MAX(o.symbol)) AS symbol,
                COALESCE(MAX(CASE WHEN o.bracket_role = 'ENTRY' THEN o.action ELSE NULL END), MAX(o.action)) AS action,
                COALESCE(
                    MAX(CASE WHEN o.bracket_role = 'ENTRY' THEN o.quantity ELSE NULL END),
                    MAX(o.quantity),
                    0
                ) AS quantity,
                MIN(
                    CASE
                        WHEN o.bracket_role = 'ENTRY' THEN DATE(COALESCE(e.executed_at, o.transmitted_at))
                        ELSE NULL
                    END
                ) AS entry_date_strict,
                MIN(DATE(COALESCE(e.executed_at, o.transmitted_at))) AS entry_date_fallback,
                MAX(DATE(ts.settled_at)) AS exit_date,
                MIN(CASE WHEN o.bracket_role = 'ENTRY' THEN o.order_id ELSE NULL END) AS parent_order_id,
                COALESCE(MAX(CASE WHEN o.bracket_role = 'ENTRY' THEN o.sec_type ELSE NULL END), MAX(o.sec_type)) AS sec_type,
                MAX(o.strategy_name) AS strategy_name,
                (ts.trade_group_id IS NOT NULL) AS is_settled,
                GROUP_CONCAT(DISTINCT e.exec_id) AS exec_ids_str,
                COALESCE(MAX(CASE WHEN o.bracket_role = 'ENTRY' THEN o.status ELSE NULL END), 'Filled') AS entry_status,
                GROUP_CONCAT(DISTINCT o.order_id) AS order_ids_str,
                GROUP_CONCAT(DISTINCT CASE WHEN o.perm_id IS NOT NULL AND o.perm_id != 0 THEN o.perm_id ELSE NULL END) AS perm_ids_str
            FROM orders o
            LEFT JOIN executions e ON o.order_id = e.order_id
            LEFT JOIN trades_settlement ts
                ON o.account_id = ts.account_id AND o.trade_group_id = ts.trade_group_id
            WHERE (
                (o.bracket_role = 'ENTRY' AND o.status IN ('Filled', 'Submitted', 'PreSubmitted'))
                OR (o.bracket_role IN ('EXIT', 'SL', 'TP') AND o.status = 'Filled')
                OR e.exec_id IS NOT NULL
                OR ts.settled_at IS NOT NULL
            )
            GROUP BY o.account_id, o.trade_group_id
            HAVING COALESCE(entry_date_strict, entry_date_fallback) IS NOT NULL
        """
        historical_trades: list[HistoricalTradeContext] = []
        async with self._db.execute(query) as cursor:
            async for row in cursor:
                account_id = str(row[0] or "")
                trade_group_id = str(row[1] or "")
                symbol = str(row[2] or "")
                action = str(row[3] or "BUY").upper()
                quantity = Decimal(str(row[4] or "0"))
                entry_date = str(row[5] or row[6] or "")
                exit_date = str(row[7]) if row[7] else None
                parent_order_id = int(row[8]) if row[8] is not None else None
                sec_type = str(row[9] or "STK")
                strategy_name = str(row[10]) if row[10] else None
                is_settled = bool(row[11])
                raw_exec_ids = str(row[12] or "")
                exec_ids = tuple(
                    x.strip() for x in raw_exec_ids.split(",") if x.strip()
                )
                entry_status = str(row[13] or "Filled")
                raw_order_ids = str(row[14] or "")
                order_ids = tuple(
                    int(x.strip())
                    for x in raw_order_ids.split(",")
                    if x.strip().lstrip("-").isdigit()
                )
                raw_perm_ids = str(row[15] or "")
                perm_ids = tuple(
                    int(x.strip())
                    for x in raw_perm_ids.split(",")
                    if x.strip().lstrip("-").isdigit()
                )

                if trade_group_id and symbol and entry_date:
                    historical_trades.append(
                        HistoricalTradeContext(
                            account_id=account_id,
                            trade_group_id=trade_group_id,
                            symbol=symbol,
                            action=action,
                            quantity=quantity,
                            entry_date=entry_date,
                            exit_date=exit_date,
                            order_ids=order_ids,
                            perm_ids=perm_ids,
                            exec_ids=exec_ids,
                            parent_order_id=parent_order_id,
                            sec_type=sec_type,
                            strategy_name=strategy_name,
                            is_settled=is_settled,
                            status=entry_status,
                        )
                    )
        return tuple(historical_trades)

    async def reconcile_trades(
        self,
        trades: tuple[FlexTradeRecord, ...],
        historical_trades: tuple[HistoricalTradeContext, ...],
        broker_positions: dict[str, Decimal] | None = None,
    ) -> tuple[int, int]:
        """Gleicht FlexTradeRecords gegen die lokale Datenbank ab und bucht fehlende Fills."""
        if not trades:
            return 0, 0

        if broker_positions is None:
            broker_positions = self._load_live_broker_positions()

        (
            existing_exec_ids,
            existing_exec_fingerprints,
        ) = await self._load_existing_executions_index()
        actions = match_flex_trades(
            trades=trades,
            historical_trades=historical_trades,
            existing_exec_ids=existing_exec_ids,
            broker_positions=broker_positions,
            existing_exec_fingerprints=existing_exec_fingerprints,
        )

        reconciled_trades_count = 0
        settled_trades_count = 0

        for action in actions:
            if action.action_type == "BROKER_HOLDING_ACTIVE":
                logger.info(
                    "Flex Query Reconciliation: Auto-Exit unterdrückt für %s (%s), da Symbol weiterhin im Broker-Depot gehalten wird.",
                    action.matched_trade_group_id,
                    action.symbol,
                )
                continue

            if (
                action.action_type != "MISSING_EXIT"
                or not action.matched_trade_group_id
            ):
                continue

            reconciled, settled = await self._reconcile_missing_exit_action(
                action=action,
                trade_group_id=action.matched_trade_group_id,
                existing_exec_ids=existing_exec_ids,
            )
            if reconciled:
                reconciled_trades_count += 1
            if settled:
                settled_trades_count += 1

        return reconciled_trades_count, settled_trades_count

    def _load_live_broker_positions(self) -> dict[str, Decimal] | None:
        """Lädt aktuelle Broker-Bestände (kontrattscharf: localSymbol für FUT)."""
        if self._ib is None or not hasattr(self._ib, "positions"):
            return None

        try:
            positions_map: dict[str, Decimal] = {}
            for position in self._ib.positions():
                raw_sec_type = (
                    str(getattr(position.contract, "secType", "") or "").strip().upper()
                )
                raw_local_symbol = str(
                    getattr(position.contract, "localSymbol", "") or ""
                ).strip()
                raw_symbol = str(getattr(position.contract, "symbol", "") or "").strip()
                effective_symbol = (
                    raw_local_symbol
                    if (raw_sec_type == "FUT" and raw_local_symbol)
                    else raw_symbol
                )
                if effective_symbol:
                    normalized_symbol = normalize_symbol(effective_symbol)
                    quantity = Decimal(str(position.position))
                    positions_map[normalized_symbol] = (
                        positions_map.get(normalized_symbol, Decimal("0.0")) + quantity
                    )
            return positions_map
        except Exception as positions_error:
            logger.warning(
                "Konnte Broker-Positionen für Flex-Reconciliation nicht abfragen: %s",
                positions_error,
            )
            return None

    async def _load_existing_executions_index(
        self,
    ) -> tuple[set[str], list[ExistingExecutionFingerprint]]:
        """Lädt bekannte Ausführungs-IDs und ID-unabhängige Fingerprints aus SQLite."""
        existing_exec_ids: set[str] = set()
        async with self._db.execute("SELECT exec_id FROM executions") as cursor:
            async for row in cursor:
                if row[0]:
                    existing_exec_ids.add(str(row[0]).strip())

        existing_exec_fingerprints: list[ExistingExecutionFingerprint] = []
        fingerprint_query = """
            SELECT o.account_id, o.symbol, o.action,
                   DATE(COALESCE(e.executed_at, o.transmitted_at)),
                   e.qty, e.price
            FROM executions e
            JOIN orders o ON e.order_id = o.order_id
            WHERE e.price IS NOT NULL AND e.qty IS NOT NULL
        """
        async with self._db.execute(fingerprint_query) as cursor:
            async for row in cursor:
                if row[0] and row[1] and row[2] and row[3]:
                    existing_exec_fingerprints.append(
                        ExistingExecutionFingerprint(
                            account_id=str(row[0]).strip(),
                            symbol=str(row[1]).strip(),
                            action=str(row[2]).strip().upper(),
                            executed_date=str(row[3]).strip(),
                            quantity=Decimal(str(row[4])),
                            price=Decimal(str(row[5])),
                        )
                    )
        return existing_exec_ids, existing_exec_fingerprints

    async def _resolve_or_create_exit_order(
        self,
        action: FlexTradeReconciliationAction,
        trade_group_id: str,
    ) -> int:
        """Findet/reaktiviert eine bestehende EXIT-Order oder erzeugt eine synthetische EXIT-Order."""
        trade = action.trade
        query_active_exit = (
            "SELECT order_id FROM orders "
            "WHERE trade_group_id = ? AND bracket_role = 'EXIT' "
            "AND status IN ('Created', 'Submitted', 'PreSubmitted') LIMIT 1"
        )
        exit_order_id: int | None = None
        async with self._db.execute(query_active_exit, (trade_group_id,)) as cursor:
            exit_row = await cursor.fetchone()
            if exit_row:
                exit_order_id = int(exit_row[0])

        if exit_order_id is None:
            query_pending_flex = (
                "SELECT o.order_id FROM orders o "
                "WHERE o.trade_group_id = ? AND o.account_id = ? "
                "AND o.bracket_role = 'EXIT' AND o.status = 'Filled' "
                "AND o.order_id < 0 AND o.target_price IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM executions e WHERE e.order_id = o.order_id) "
                "ORDER BY o.order_id ASC LIMIT 1"
            )
            async with self._db.execute(
                query_pending_flex, (trade_group_id, trade.account_id)
            ) as cursor:
                pending_row = await cursor.fetchone()
                if pending_row:
                    exit_order_id = int(pending_row[0])
                    await self._db.execute(
                        "UPDATE orders SET quantity = ?, target_price = ? WHERE order_id = ?",
                        (int(trade.quantity), str(trade.price), exit_order_id),
                    )

        if exit_order_id is not None:
            await self._db.execute(
                """
                UPDATE orders
                SET status = 'Cancelled'
                WHERE trade_group_id = ? AND bracket_role IN ('SL', 'TP', 'EXIT')
                  AND status IN ('Created', 'Submitted', 'PreSubmitted')
                  AND order_id != ?
                """,
                (trade_group_id, exit_order_id),
            )
            await self._db.execute(
                "UPDATE orders SET status = 'Filled' WHERE order_id = ?",
                (exit_order_id,),
            )
            return exit_order_id

        await self._db.execute(
            """
            UPDATE orders
            SET status = 'Cancelled'
            WHERE trade_group_id = ? AND bracket_role IN ('SL', 'TP', 'EXIT')
              AND status IN ('Created', 'Submitted', 'PreSubmitted')
            """,
            (trade_group_id,),
        )

        idempotency_digest = hashlib.sha256(
            f"FLEX_EXIT_{trade_group_id}_{trade.account_id}_{trade.trade_id}".encode()
        ).hexdigest()
        exit_order_id = -1 * (int(idempotency_digest[:12], 16) % 1_000_000_000 + 1)
        await self._db.execute(
            """
            INSERT INTO orders (
                order_id, perm_id, parent_id, trade_group_id, account_id,
                bracket_role, symbol, sec_type, exchange, action, quantity,
                order_type, target_price, tif, strategy_name, status, transmitted_at
            ) VALUES (?, NULL, ?, ?, ?, 'EXIT', ?, ?, ?, ?, ?, 'MKT', ?, 'DAY', ?, 'Filled', CURRENT_TIMESTAMP)
            """,
            (
                exit_order_id,
                action.matched_parent_order_id,
                trade_group_id,
                trade.account_id,
                action.symbol or trade.symbol,
                action.sec_type,
                normalize_routing_exchange(
                    action.sec_type or trade.sec_type,
                    trade.exchange,
                ),
                trade.buy_sell,
                int(trade.quantity),
                str(trade.price),
                action.strategy_name,
            ),
        )
        return exit_order_id

    async def _reconcile_missing_exit_action(
        self,
        action: FlexTradeReconciliationAction,
        trade_group_id: str,
        existing_exec_ids: set[str],
    ) -> tuple[bool, bool]:
        """Bucht eine fehlende EXIT-Ausführung atomar nach und stößt Settlement an."""
        trade = action.trade
        logger.warning(
            "Flex Query Reconciliation: Fehlende EXIT-Ausführung erkannt. Buche Trade nach.",
            extra={
                "trade_group_id": trade_group_id,
                "symbol": trade.symbol,
                "exec_id": trade.trade_id,
                "price": float(trade.price),
                "qty": float(trade.quantity),
            },
        )

        try:
            async with transaction(self._db):
                exit_order_id = await self._resolve_or_create_exit_order(
                    action, trade_group_id
                )
                exec_id = (
                    trade.trade_id or f"FLEX_EXEC_{trade_group_id}_{exit_order_id}"
                )
                await self._db.execute(
                    """
                    INSERT INTO executions (
                        exec_id, order_id, price, qty, commission, currency, executed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (exec_id) DO NOTHING
                    """,
                    (
                        exec_id,
                        exit_order_id,
                        str(trade.price),
                        str(trade.quantity),
                        str(abs(trade.total_commission)),
                        trade.currency,
                        parse_ibkr_date(trade.date_time),
                    ),
                )
                existing_exec_ids.add(exec_id)

            settled = await settle_trade_group(
                self._db,
                trade_group_id=trade_group_id,
                account_id=trade.account_id,
                notifier=self._notifier,
            )
            return True, bool(settled)
        except Exception as reconcile_error:
            logger.exception(
                "Flex Query Reconciliation: Fehler beim Nachbuchen von %s (%s); fahre mit übrigen Trades fort: %s",
                trade_group_id,
                trade.symbol,
                reconcile_error,
            )
            return False, False

    async def reconcile_from_xml(self, xml_content: str) -> ReconciliationReport:
        """Führt den Abgleich für ein übergebenes Flex-Statement-XML durch."""
        parsed = parse_flex_statement(xml_content)
        historical_trades = await self.fetch_historical_trades()
        ledger_rows = match_flex_statement(parsed, historical_trades=historical_trades)

        total_parsed = (
            len(parsed.trade_fees)
            + len(parsed.borrow_fees)
            + len(parsed.dividend_accruals)
            + len(parsed.cash_transactions)
        )

        inserted_count = 0
        skipped_duplicate_count = 0
        allocated_to_trades_count = 0
        account_level_count = 0
        total_trade_adjustments_base = Decimal("0.0")
        total_account_expenses_base = Decimal("0.0")

        insert_sql = """
            INSERT INTO cash_ledger (
                account_id,
                trade_group_id,
                symbol,
                category,
                description,
                amount,
                currency,
                fx_rate_to_base,
                amount_in_base,
                status,
                effective_date,
                settled_date,
                source,
                external_reference_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (account_id, external_reference_id, category, status) DO NOTHING
        """

        inserted_rows: list[CashLedgerRow] = []

        async with transaction(self._db):
            for row in ledger_rows:
                cursor = await self._db.execute(
                    insert_sql,
                    (
                        row.account_id,
                        row.trade_group_id,
                        row.symbol,
                        row.category,
                        row.description,
                        str(row.amount),
                        row.currency,
                        str(row.fx_rate_to_base),
                        str(row.amount_in_base),
                        row.status,
                        row.effective_date,
                        row.settled_date,
                        row.source,
                        row.external_reference_id,
                    ),
                )
                if cursor.rowcount > 0:
                    inserted_count += 1
                    inserted_rows.append(row)
                    if row.trade_group_id is not None:
                        allocated_to_trades_count += 1
                        total_trade_adjustments_base += row.amount_in_base
                    else:
                        account_level_count += 1
                        total_account_expenses_base += row.amount_in_base
                else:
                    skipped_duplicate_count += 1

        for inserted_row in inserted_rows:
            allocation_scope = (
                "TRADE" if inserted_row.trade_group_id is not None else "ACCOUNT"
            )
            logger.info(
                "Flex Cash-Ledger gebucht [%s]: date=%s | symbol=%s | group=%s | category=%s | amount=%s %s (base=%s) | status=%s | desc=%s",
                allocation_scope,
                inserted_row.effective_date,
                inserted_row.symbol or "-",
                inserted_row.trade_group_id or "-",
                inserted_row.category,
                inserted_row.amount,
                inserted_row.currency,
                inserted_row.amount_in_base,
                inserted_row.status,
                inserted_row.description,
            )

        # Trades abgleichen (fehlende Ausführungen nachbuchen & abrechnen)
        reconciled_trades_count, settled_trades_count = await self.reconcile_trades(
            parsed.trades, historical_trades
        )

        report = ReconciliationReport(
            account_id=parsed.account_id,
            from_date=parsed.from_date,
            to_date=parsed.to_date,
            total_parsed=total_parsed,
            inserted_count=inserted_count,
            skipped_duplicate_count=skipped_duplicate_count,
            allocated_to_trades_count=allocated_to_trades_count,
            account_level_count=account_level_count,
            total_trade_adjustments_base=total_trade_adjustments_base,
            total_account_expenses_base=total_account_expenses_base,
            reconciled_trades_count=reconciled_trades_count,
            settled_trades_count=settled_trades_count,
        )

        logger.info(
            "Flex Query Reconciliation abgeschlossen: %d neue Einträge verbucht (%d Duplikate übersprungen). Trade-Allokationen: %d (%.2f Base), Account-Ausgaben: %d (%.2f Base), Trades abgeglichen: %d, abgewickelt: %d",
            report.inserted_count,
            report.skipped_duplicate_count,
            report.allocated_to_trades_count,
            report.total_trade_adjustments_base,
            report.account_level_count,
            report.total_account_expenses_base,
            report.reconciled_trades_count,
            report.settled_trades_count,
        )

        return report

    async def sync_and_reconcile(
        self,
        token: str | None = None,
        query_id: str | None = None,
    ) -> ReconciliationReport:
        """Ruft das Statement via Web Service ab und führt den Abgleich durch."""
        if not self._client:
            from app.services.flex_query.client import FlexWebServiceClient

            self._client = FlexWebServiceClient(self._config)

        xml_content = await self._client.fetch_statement(token=token, query_id=query_id)
        report = await self.reconcile_from_xml(xml_content)

        if self._notifier and self._notifier.is_active:
            try:
                await self._notifier.send_flex_reconciliation_summary(report)
            except Exception as notify_err:
                logger.error(
                    "Fehler beim Senden der Flex-Zusammenfassung an Telegram: %s",
                    notify_err,
                )

        return report
