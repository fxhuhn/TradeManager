"""Chaos-, Concurrency-, Race-Condition- und Batch-Burst-Tests für TradeManager."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import aiosqlite
import pytest

from app.core.config import Config
from app.core.db import get_db, run_migrations
from app.services.alert_watcher import AlertState
from app.services.importer import run_csv_import
from app.trading.callbacks import TwsCallbacksManager
from app.trading.settlement import trigger_settlement


@pytest.mark.chaos
@pytest.mark.asyncio
async def test_concurrent_settlement_and_status_monotonicity_race(
    tmp_path: Path,
    test_config: Config,
) -> None:
    """Prüft Race-Conditions via asyncio.gather: kein Doppel-Settlement, keine Status-Regression, perm_id-Erhalt."""
    # Arrange: Echte SQLite-WAL-Datei
    db_path = tmp_path / "chaos_race.db"
    init_db = await get_db(db_path)
    await run_migrations(init_db)
    await init_db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status
        ) VALUES
            (5001, 777001, NULL, 'RACE_TG_1', 'DU123456', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', '150.00', 'DAY', 'Momentum', 'Filled'),
            (5002, 777002, 5001, 'RACE_TG_1', 'DU123456', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LMT', '155.00', 'GTC', 'Momentum', 'Filled'),
            (5003, 777003, NULL, 'RACE_TG_2', 'DU123456', 'ENTRY', 'MSFT', 'STK', 'SMART', 'BUY', 10, 'LMT', '400.00', 'DAY', 'Momentum', 'PreSubmitted')
        """
    )
    await init_db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES
            ('EX_RACE_E', 5001, '150.00', '10', '1.00', 'USD', '2026-10-15 14:00:00'),
            ('EX_RACE_X', 5002, '155.00', '10', '1.00', 'USD', '2026-10-15 15:00:00')
        """
    )
    await init_db.commit()
    await init_db.close()

    async def wal_db_factory() -> aiosqlite.Connection:
        return await get_db(db_path)

    notifier = MagicMock()
    notifier.is_active = True
    notifier.send_message = AsyncMock(return_value=True)
    notifier.send_order_failed = AsyncMock(return_value=True)

    callbacks = TwsCallbacksManager(
        db_factory=wal_db_factory,
        interactive_brokers=MagicMock(),
        notifier=notifier,
        config=test_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Act: 5 parallele Settlement-Trigger + parallele verspätete Status-Regressions-Updates (perm_id=0)
    await asyncio.gather(
        *(
            trigger_settlement(wal_db_factory, "RACE_TG_1", "DU123456", notifier)
            for _ in range(5)
        ),
        *(
            callbacks._update_order_status_db(
                order_id=5003, status="Submitted", permanent_id=0
            )
            for _ in range(5)
        ),
    )

    # Assert: Genau 1 Settlement + genau 1 Telegram-Meldung; Order 5003 bleibt PreSubmitted mit perm_id=777003
    verify_conn = await wal_db_factory()
    try:
        async with verify_conn.execute(
            "SELECT COUNT(*) AS cnt FROM trades_settlement WHERE trade_group_id = 'RACE_TG_1'"
        ) as cur:
            row = await cur.fetchone()
            assert row is not None and row["cnt"] == 1

        async with verify_conn.execute(
            "SELECT status, perm_id FROM orders WHERE order_id = 5003"
        ) as cur:
            order_row = await cur.fetchone()
            assert order_row is not None
            assert order_row["status"] == "PreSubmitted"
            assert order_row["perm_id"] == 777003
    finally:
        await verify_conn.close()

    assert notifier.send_message.await_count == 1


@pytest.mark.chaos
@pytest.mark.asyncio
async def test_sqlite_wal_concurrent_readers_and_locked_error_handling(
    tmp_path: Path,
    test_config: Config,
) -> None:
    """Prüft parallele WAL-Zugriffe und Fail-Closed-Verhalten bei OperationalError('database is locked')."""
    db_path = tmp_path / "chaos_wal.db"
    init_db = await get_db(db_path)
    await run_migrations(init_db)
    await init_db.close()

    async def reader_task(idx: int) -> int:
        conn = await get_db(db_path)
        try:
            async with conn.execute("SELECT COUNT(*) AS cnt FROM orders") as cur:
                row = await cur.fetchone()
                return int(row["cnt"]) if row else -1
        finally:
            await conn.close()

    results = await asyncio.gather(*(reader_task(i) for i in range(10)))
    assert results == [0] * 10

    # Simulierter OperationalError('database is locked') bei DB-Abfrage in trigger_settlement wird sauber abgefangen
    locked_db = MagicMock()
    locked_db.execute.side_effect = aiosqlite.OperationalError("database is locked")
    locked_db.close = AsyncMock()

    async def locked_db_factory() -> aiosqlite.Connection:
        return locked_db

    mock_notifier = MagicMock(send_message=AsyncMock())
    # Darf nicht ungehandelt crashen (Fail-Closed & Error-Logging)
    await trigger_settlement(locked_db_factory, "LOCKED_TG", "DU123456", mock_notifier)
    mock_notifier.send_message.assert_not_awaited()
    locked_db.close.assert_awaited_once()


@pytest.mark.chaos
@pytest.mark.slow
@pytest.mark.asyncio
async def test_batch_burst_250_brackets_import_queue_and_alert_state_pruning(
    tmp_path: Path,
    test_config: Config,
    db: aiosqlite.Connection,
) -> None:
    """Stress-Test: Import von 250 Bracket-Gruppen (500 Orders) + Queue-Integrität + AlertState-Pruning."""
    # Arrange: 250 Brackets (500 Zeilen) generieren
    header = "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
    rows: list[str] = [header]
    for idx in range(250):
        group_id = f"BURST_{idx:04d}"
        symbol = f"SYM{idx:03d}"
        rows.append(
            f"{group_id},ENTRY,{symbol},STK,SMART,DU123456,BUY,10,LMT,100.00,DAY,Momentum,USD\n"
        )
        rows.append(
            f"{group_id},TP,{symbol},STK,SMART,DU123456,SELL,10,LMT,110.00,GTC,Momentum,USD\n"
        )

    csv_file = tmp_path / "orders_2026_10_20.csv"
    csv_file.write_text("".join(rows), encoding="utf-8-sig")

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["DU123456"]
    mock_ib.isConnected.return_value = True
    mock_ib.positions.return_value = []
    mock_ib.accountValues.return_value = [
        MagicMock(account="DU123456", tag="NetLiquidation", value="1000000"),
        MagicMock(account="DU123456", tag="AvailableFunds", value="500000"),
        MagicMock(account="DU123456", tag="TotalCashValue", value="500000"),
    ]
    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)
    queue: asyncio.Queue[str] = asyncio.Queue()

    # Act
    queued_groups = await run_csv_import(
        db=db,
        interactive_brokers=mock_ib,
        csv_path=csv_file,
        queue=queue,
        notifier=notifier,
        config=test_config,
    )

    # Assert: Exakt 250 Trade-Gruppen in Queue und 500 Orders in SQLite
    assert len(queued_groups) == 250
    assert queue.qsize() == 250

    async with db.execute("SELECT COUNT(*) AS cnt FROM orders") as cur:
        count_row = await cur.fetchone()
        assert count_row is not None and count_row["cnt"] == 500

    # AlertState-Pruning unter Burst (kein unbegrenztes Memory-Wachstum)
    state = AlertState()
    for order_id in range(1, 501):
        state.mark_unconfirmed_order_reported(order_id)
    state.prune_unconfirmed_orders(active_unconfirmed_order_ids={1, 2})
    assert state.is_unconfirmed_order_reported(1) is True
    assert state.is_unconfirmed_order_reported(500) is False
