"""Ungemockte End-to-End-Pipeline-Tests mit echter SQLite-WAL-DB und StatefulFakeIBKR.

Keiner der internen Services (csv_reader, importer, execution_worker, callbacks,
settlement, recovery) wird gemockt; ausschließlich die äußerste IBKR-/Telegram-Grenze
ist über StatefulFakeIBKR bzw. MockTelegramNotifier angebunden.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import aiosqlite
import pytest

from app.core.config import Config
from app.core.db import get_db, run_migrations
from app.services.importer import _process_daily_csv_file
from app.trading.callbacks import TwsCallbacksManager
from app.trading.recovery import reconcile_broker_positions
from app.trading.settlement import trigger_settlement
from app.trading.worker import execution_worker
from tests.e2e.fake_ibkr import StatefulFakeIBKR


def _make_mock_notifier() -> MagicMock:
    """Erstellt einen asynchronen TelegramNotifier-Stub ohne Netzwerkzugriff."""
    notifier = MagicMock()
    notifier.is_active = True
    notifier.send_message = AsyncMock(return_value=True)
    notifier.send_importer_info = AsyncMock(return_value=True)
    notifier.send_bracket_order_submitted = AsyncMock(return_value=True)
    notifier.send_order_filled = AsyncMock(return_value=True)
    notifier.send_order_failed = AsyncMock(return_value=True)
    notifier.send_broker_connection_status = AsyncMock(return_value=True)
    notifier.send_external_liquidation_alert = AsyncMock(return_value=True)
    notifier.send_high_margin_usage_warning = AsyncMock(return_value=True)
    notifier.send_margin_limit_exceeded = AsyncMock(return_value=True)
    return notifier


async def _wait_for_condition(
    predicate,
    timeout_s: float = 3.0,
    interval_s: float = 0.02,
) -> None:
    """Wartet deterministisch auf das Eintreten einer asynchronen Bedingung."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await asyncio.sleep(interval_s)
    raise AssertionError("E2E-Bedingung wurde innerhalb des Timeouts nicht erreicht.")


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_e2e_bracket_partial_fills_settlement_and_bak_archive(
    tmp_path: Path,
    test_config: Config,
) -> None:
    """E2E Szenario A: CSV -> Importer -> Queue -> Worker -> 2 Partial Fills -> Settlement -> .bak."""
    # Arrange: Echte SQLite-WAL-Datei + echte Migrationen
    db_path = tmp_path / "e2e_trading.db"
    init_db = await get_db(db_path)
    await run_migrations(init_db)
    await init_db.close()

    async def wal_db_factory() -> aiosqlite.Connection:
        return await get_db(db_path)

    fake_ib = StatefulFakeIBKR(account_id="DU123456")
    notifier = _make_mock_notifier()
    queue: asyncio.Queue[str] = asyncio.Queue()

    async def settlement_cb(trade_group_id: str, account_id: str) -> None:
        await trigger_settlement(wal_db_factory, trade_group_id, account_id, notifier)

    callbacks = TwsCallbacksManager(
        db_factory=wal_db_factory,
        interactive_brokers=fake_ib,  # type: ignore[arg-type]
        notifier=notifier,
        config=test_config,
        trigger_settlement_callback=settlement_cb,
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    callbacks.register_all()

    worker_task = asyncio.create_task(
        execution_worker(
            db_factory=wal_db_factory,
            interactive_brokers=fake_ib,  # type: ignore[arg-type]
            queue=queue,
            notifier=notifier,
            config=test_config,
            is_broker_connected=lambda: callbacks.is_broker_connected,
            broker_connected_event=callbacks.broker_connected_event,
        )
    )

    data_dir = tmp_path / "orders"
    data_dir.mkdir()
    csv_file = data_dir / "orders_2026_10_15.csv"
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
        "E2E_AAPL_01,ENTRY,AAPL,STK,SMART,DU123456,BUY,100,LMT,150.00,DAY,Momentum,USD\n"
        "E2E_AAPL_01,TP,AAPL,STK,SMART,DU123456,SELL,100,LMT,155.00,GTC,Momentum,USD\n"
        "E2E_AAPL_01,SL,AAPL,STK,SMART,DU123456,SELL,100,STP,145.00,GTC,Momentum,USD\n",
        encoding="utf-8-sig",
    )

    try:
        # Act 1: Realer CSV-Import + Worker-Übermittlung + Archivierung
        await _process_daily_csv_file(
            db_factory=wal_db_factory,
            interactive_brokers=fake_ib,  # type: ignore[arg-type]
            csv_file=csv_file,
            queue=queue,
            notifier=notifier,
            config=test_config,
        )

        # Assert 1: CSV erfolgreich als .bak archiviert, 3 Orders bei Fake-IBKR platziert
        assert not csv_file.exists()
        assert (data_dir / "archive" / "orders_2026_10_15.csv.bak").exists()
        assert len(fake_ib.trades_by_order_id) == 3

        # Order-IDs aus echter DB auslesen
        conn = await wal_db_factory()
        try:
            async with conn.execute(
                "SELECT order_id, bracket_role FROM orders WHERE trade_group_id = 'E2E_AAPL_01'"
            ) as cursor:
                roles = {
                    row["bracket_role"]: row["order_id"]
                    for row in await cursor.fetchall()
                }
        finally:
            await conn.close()

        entry_id = roles["ENTRY"]
        tp_id = roles["TP"]

        # Act 2: 2 Teilausführungen ENTRY (40 @ 149.90 + 60 @ 150.10 -> VWAP 150.02) + EXIT TP (100 @ 155.00)
        await fake_ib.emit_fill(
            entry_id,
            "EX_E1",
            shares=40.0,
            price=149.90,
            commission=0.50,
            is_final=False,
        )
        await fake_ib.emit_fill(
            entry_id, "EX_E2", shares=60.0, price=150.10, commission=0.50, is_final=True
        )
        await fake_ib.emit_fill(
            tp_id, "EX_X1", shares=100.0, price=155.00, commission=1.00, is_final=True
        )

        # Warten bis asynchrones Settlement in SQLite persistiert ist
        async def _settlement_present() -> bool:
            check_conn = await wal_db_factory()
            try:
                async with check_conn.execute(
                    "SELECT COUNT(*) AS cnt FROM trades_settlement WHERE trade_group_id = 'E2E_AAPL_01'"
                ) as cur:
                    row = await cur.fetchone()
                    return bool(row and row["cnt"] == 1)
            finally:
                await check_conn.close()

        await _wait_for_condition(_settlement_present)

        # Assert 2: Exakte Finanzmathematik in trades_settlement (Decimal)
        verify_conn = await wal_db_factory()
        try:
            async with verify_conn.execute(
                "SELECT * FROM trades_settlement WHERE trade_group_id = 'E2E_AAPL_01'"
            ) as cur:
                settlement = await cur.fetchone()
        finally:
            await verify_conn.close()

        assert settlement is not None
        assert Decimal(str(settlement["avg_entry_price"])) == Decimal("150.02")
        assert Decimal(str(settlement["avg_exit_price"])) == Decimal("155.0")
        assert Decimal(str(settlement["total_commissions"])) == Decimal("2.0")
        # Gross PnL = (155.00 - 150.02) * 100 = 498.00; Net = 498.00 - 2.00 = 496.00
        assert Decimal(str(settlement["net_pnl"])) == Decimal("496.0")
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_e2e_wan_outage_error_1100_requeues_and_resubmits_cleanly(
    tmp_path: Path,
    test_config: Config,
) -> None:
    """E2E Szenario B: Error 1100 während Submission -> Re-Queue (Created) -> Error 1102 -> sauberer Resubmit."""
    db_path = tmp_path / "e2e_outage.db"
    init_db = await get_db(db_path)
    await run_migrations(init_db)
    await init_db.close()

    async def wal_db_factory() -> aiosqlite.Connection:
        return await get_db(db_path)

    fake_ib = StatefulFakeIBKR(account_id="DU123456")
    fake_ib.inject_error_1100_on_next_place = True
    notifier = _make_mock_notifier()
    queue: asyncio.Queue[str] = asyncio.Queue()

    callbacks = TwsCallbacksManager(
        db_factory=wal_db_factory,
        interactive_brokers=fake_ib,  # type: ignore[arg-type]
        notifier=notifier,
        config=test_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    callbacks.register_all()

    worker_task = asyncio.create_task(
        execution_worker(
            db_factory=wal_db_factory,
            interactive_brokers=fake_ib,  # type: ignore[arg-type]
            queue=queue,
            notifier=notifier,
            config=test_config,
            is_broker_connected=lambda: callbacks.is_broker_connected,
            broker_connected_event=callbacks.broker_connected_event,
        )
    )

    # Order in echter DB anlegen und in Queue legen
    seed_conn = await wal_db_factory()
    try:
        await seed_conn.execute(
            """
            INSERT INTO orders (
                order_id, parent_id, trade_group_id, account_id, bracket_role,
                symbol, sec_type, exchange, action, quantity, order_type, target_price,
                tif, strategy_name, status
            ) VALUES (
                -1, NULL, 'E2E_WAN_01', 'DU123456', 'ENTRY',
                'MSFT', 'STK', 'SMART', 'BUY', 10, 'LMT', '400.00',
                'DAY', 'Momentum', 'Created'
            )
            """
        )
        await seed_conn.commit()
    finally:
        await seed_conn.close()

    try:
        await queue.put("E2E_WAN_01")

        # Warten bis Error 1100 den WAN-Status synchron auf False gesetzt hat
        async def _wan_disconnected() -> bool:
            return not callbacks.is_broker_connected

        await _wait_for_condition(_wan_disconnected)

        # Warten bis Worker Order wieder auf Created zurückgesetzt hat, dann Reconnect (Error 1102)
        async def _reverted_to_created() -> bool:
            check_conn = await wal_db_factory()
            try:
                async with check_conn.execute(
                    "SELECT status FROM orders WHERE trade_group_id = 'E2E_WAN_01'"
                ) as cur:
                    row = await cur.fetchone()
                    return bool(row and row["status"] == "Created")
            finally:
                await check_conn.close()

        await _wait_for_condition(_reverted_to_created)
        fake_ib.errorEvent.emit(
            -1, 1102, "Connectivity between IB and TWS has been restored.", None
        )
        # Re-Enqueue nach Recovery-Zyklus
        await queue.put("E2E_WAN_01")

        # Warten bis Order nach Reconnect mit echter perm_id > 0 PreSubmitted ist
        async def _confirmed_after_reconnect() -> bool:
            check_conn = await wal_db_factory()
            try:
                async with check_conn.execute(
                    "SELECT status, perm_id FROM orders WHERE trade_group_id = 'E2E_WAN_01'"
                ) as cur:
                    rows = await cur.fetchall()
                    return (
                        len(rows) == 1
                        and rows[0]["status"] == "PreSubmitted"
                        and (rows[0]["perm_id"] or 0) > 0
                    )
            finally:
                await check_conn.close()

        await _wait_for_condition(_confirmed_after_reconnect)

        # Assert: Genau 1 Order-Zeile (keine Duplikate), Status PreSubmitted, perm_id > 0
        assert callbacks.is_broker_connected is True
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_e2e_external_liquidation_cancels_orphans_and_settles(
    tmp_path: Path,
    test_config: Config,
) -> None:
    """E2E Szenario C: Externe Broker-Liquidation -> Child-Cancel + synthetisches Exit + Settlement."""
    db_path = tmp_path / "e2e_liquidation.db"
    init_db = await get_db(db_path)
    await run_migrations(init_db)
    await init_db.close()

    async def wal_db_factory() -> aiosqlite.Connection:
        return await get_db(db_path)

    fake_ib = StatefulFakeIBKR(account_id="DU123456")
    notifier = _make_mock_notifier()

    # Bestehende offene Long-Position in SQLite (ENTRY Filled + SL/TP PreSubmitted)
    seed_conn = await wal_db_factory()
    try:
        await seed_conn.execute(
            """
            INSERT INTO orders (
                order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
                symbol, sec_type, exchange, action, quantity, order_type, target_price,
                tif, strategy_name, status, transmitted_at
            ) VALUES
                (2001, 5001, NULL, 'E2E_LIQ_01', 'DU123456', 'ENTRY', 'NVDA', 'STK', 'SMART', 'BUY', 20, 'LMT', '120.00', 'DAY', 'Momentum', 'Filled', '2026-10-15 14:00:00'),
                (2002, 5002, 2001, 'E2E_LIQ_01', 'DU123456', 'SL', 'NVDA', 'STK', 'SMART', 'SELL', 20, 'STP', '110.00', 'GTC', 'Momentum', 'PreSubmitted', '2026-10-15 14:00:00'),
                (2003, 5003, 2001, 'E2E_LIQ_01', 'DU123456', 'TP', 'NVDA', 'STK', 'SMART', 'SELL', 20, 'LMT', '135.00', 'GTC', 'Momentum', 'PreSubmitted', '2026-10-15 14:00:00')
            """
        )
        await seed_conn.execute(
            """
            INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
            VALUES ('EX_LIQ_ENTRY', 2001, '120.00', '20', '1.00', 'USD', '2026-10-15 14:01:00')
            """
        )
        await seed_conn.commit()
    finally:
        await seed_conn.close()

    # Offene Child-Orders im Fake-Broker hinterlegen, aber Broker-Position = 0 (extern geschlossen!)
    nvda_contract = SimpleNamespace(
        symbol="NVDA",
        localSymbol="NVDA",
        secType="STK",
        exchange="SMART",
        currency="USD",
    )
    for oid, perm in ((2002, 5002), (2003, 5003)):
        fake_ib.trades_by_order_id[oid] = SimpleNamespace(
            contract=nvda_contract,
            order=SimpleNamespace(
                orderId=oid, permId=perm, action="SELL", totalQuantity=20.0
            ),
            orderStatus=SimpleNamespace(
                orderId=oid,
                permId=perm,
                status="PreSubmitted",
                filled=0.0,
                remaining=20.0,
                avgFillPrice=0.0,
            ),
            fills=[],
            log=[],
        )
    # Position NVDA ist beim Broker auf 0 gefallen (mit Positions-Snapshot, um Empty-Cache-Guard zu passieren)
    fake_ib.broker_positions = [
        SimpleNamespace(
            account="DU123456",
            contract=nvda_contract,
            position=0.0,
            avgCost=0.0,
        )
    ]
    # Verifizierter TWS-Fill für den externen Close
    fake_ib.broker_fills.append(
        SimpleNamespace(
            contract=nvda_contract,
            execution=SimpleNamespace(
                execId="EX_LIQ_EXT_1",
                orderId=9999,
                permId=99999,
                acctNumber="DU123456",
                side="SLD",
                shares=20.0,
                price=112.50,
                time=datetime.now(UTC),
            ),
            commissionReport=SimpleNamespace(
                execId="EX_LIQ_EXT_1",
                commission=1.00,
                currency="USD",
            ),
            time=datetime.now(UTC),
        )
    )

    # Act: Reale Broker-Positions-Reconciliation ausführen
    async def liq_settlement_cb(trade_group_id: str, account_id: str) -> None:
        await trigger_settlement(wal_db_factory, trade_group_id, account_id, notifier)

    recon_conn = await wal_db_factory()
    try:
        await reconcile_broker_positions(
            database_connection=recon_conn,
            interactive_brokers_session=fake_ib,  # type: ignore[arg-type]
            notifier=notifier,
            trigger_settlement_callback=liq_settlement_cb,
        )
    finally:
        await recon_conn.close()

    # Assert: Verwaiste Child-Orders wurden storniert, synthetisches Settlement gebucht, Alert gesendet
    assert 2002 in fake_ib.cancelled_order_ids
    assert 2003 in fake_ib.cancelled_order_ids
    notifier.send_external_liquidation_alert.assert_awaited_once()

    verify_conn = await wal_db_factory()
    try:
        async with verify_conn.execute(
            "SELECT order_id, status FROM orders WHERE order_id IN (2002, 2003)"
        ) as cur:
            child_statuses = {
                row["order_id"]: row["status"] for row in await cur.fetchall()
            }
        async with verify_conn.execute(
            "SELECT * FROM trades_settlement WHERE trade_group_id = 'E2E_LIQ_01'"
        ) as cur:
            settlement = await cur.fetchone()
    finally:
        await verify_conn.close()

    assert child_statuses == {2002: "Cancelled", 2003: "Cancelled"}
    assert settlement is not None
    assert Decimal(str(settlement["avg_entry_price"])) == Decimal("120.0")
    assert Decimal(str(settlement["avg_exit_price"])) == Decimal("112.5")
    # Gross = (112.50 - 120.00) * 20 = -150.00; Fees = 2.00 -> Net = -152.00
    assert Decimal(str(settlement["net_pnl"])) == Decimal("-152.0")
