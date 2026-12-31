# filename: tests/trading/test_recovery.py
"""Unit and integration tests for state recovery and broker position reconciliation in app.trading.recovery."""

import asyncio
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.core.config import AccountConfig, AppConfig, Config, TelegramConfig, TwsConfig
from app.services.alert_watcher import order_status_sync_loop
from app.trading.recovery import reconcile_broker_positions, run_recovery


@pytest.fixture
def mock_config() -> Config:
    """Erstellt ein Mock-Konfigurationsobjekt fuer die Tests."""
    tws = TwsConfig(
        host="127.0.0.1",
        port=7496,
        client_id=0,
        connection_timeout_s=10.0,
        reconnect_initial_delay_s=5.0,
        reconnect_max_attempts=10,
        reconnect_max_delay_s=120.0,
        request_timeout_s=10.0,
        completed_orders_timeout_s=15.0,
    )
    app = AppConfig(
        max_retries=3,
        order_rate_limit_s=0.02,
        dead_order_threshold_minutes=15,
        alert_watcher_interval_s=60,
        csv_watcher_interval_s=60,
        order_sync_interval_s=1,
        retry_backoff_base_s=5.0,
        shutdown_join_timeout_s=15.0,
        database_timeout_s=30.0,
        max_csv_size_bytes=5242880,
        log_file_path="data/app.log",
        log_rotation_backup_count=5,
    )
    account = AccountConfig()
    telegram = TelegramConfig(
        bot_token="test_token",
        chat_id="test_chat",
        rate_limit_delay_s=1.5,
        request_timeout_s=10.0,
    )
    return Config(tws=tws, app=app, account=account, telegram=telegram)


@pytest.mark.asyncio
async def test_order_status_sync_loop_calls_run_recovery(mock_config: Config) -> None:
    """
    Prueft, dass der Sync-Hintergrund-Loop periodisch
    die run_recovery Logik aufruft.
    """
    mock_db_conn = AsyncMock()
    mock_db_conn.close = AsyncMock()

    async def db_factory():
        return mock_db_conn

    mock_interactive_brokers = MagicMock()
    mock_notifier = MagicMock()
    mock_queue = asyncio.Queue()
    mock_trigger_settlement = AsyncMock()

    with patch(
        "app.services.alert_watcher.run_recovery", new_callable=AsyncMock
    ) as mock_run_recovery:
        sync_task = asyncio.create_task(
            order_status_sync_loop(
                db_factory=db_factory,
                interactive_brokers=mock_interactive_brokers,
                queue=mock_queue,
                notifier=mock_notifier,
                trigger_settlement_callback=mock_trigger_settlement,
                config=mock_config,
                interval_seconds=1,
            )
        )

        await asyncio.sleep(1.5)
        sync_task.cancel()

        try:
            await sync_task
        except asyncio.CancelledError:
            pass

        mock_run_recovery.assert_called()


@pytest.mark.asyncio
async def test_recovery_syncs_presubmitted_order_to_submitted(
    db, mock_config: Config
) -> None:
    """
    Prueft, dass run_recovery eine lokale Order im Status 'PreSubmitted',
    die in TWS aktiv ist, in der Datenbank auf 'Submitted' aktualisiert.
    """
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            42,
            0,
            None,
            "20260601_TurnoverTiming_0.5_001",
            "DU123456",
            "ENTRY",
            "MU",
            "STK",
            "SMART",
            "BUY",
            2,
            "LMT",
            938.82,
            "DAY",
            "TurnoverTiming_0.5",
            "PreSubmitted",
        ),
    )
    await db.commit()

    mock_trade = MagicMock()
    mock_trade.order.orderId = 42
    mock_trade.order.permId = 987654321
    mock_trade.orderStatus.status = "Submitted"

    mock_interactive_brokers = MagicMock()
    mock_interactive_brokers.reqOpenOrdersAsync = AsyncMock()
    mock_interactive_brokers.reqCompletedOrdersAsync = AsyncMock()
    mock_interactive_brokers.openTrades.return_value = [mock_trade]
    mock_interactive_brokers.trades.return_value = [mock_trade]

    mock_notifier = MagicMock()
    mock_queue = asyncio.Queue()
    mock_trigger_settlement = AsyncMock()

    await run_recovery(
        database_connection=db,
        interactive_brokers_session=mock_interactive_brokers,
        queue=mock_queue,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
        config=mock_config,
    )

    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 42"
    ) as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Submitted"
        assert row["perm_id"] == 987654321


@pytest.mark.asyncio
async def test_recovery_recovers_filled_entry_with_active_child(
    db, mock_config: Config
) -> None:
    """
    Prüft, dass eine ENTRY-Order, die in TWS nicht mehr aktiv oder abgeschlossen gelistet ist,
    aber eine aktive Child-Order (z. B. TP) besitzt, korrekt als 'Filled' rekonstruiert wird.
    """
    await db.execute("DELETE FROM orders")
    await db.commit()
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            177,
            48380410,
            None,
            "890_DipBuyer_BG",
            "DU123456",
            "ENTRY",
            "BG",
            "STK",
            "SMART",
            "BUY",
            21,
            "LMT",
            115.17,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            178,
            48380411,
            177,
            "890_DipBuyer_BG",
            "DU123456",
            "TP",
            "BG",
            "STK",
            "SMART",
            "SELL",
            21,
            "LOC",
            122.47,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_trade_child = MagicMock()
    mock_trade_child.order.orderId = 178
    mock_trade_child.order.permId = 48380411
    mock_trade_child.orderStatus.status = "Submitted"

    mock_interactive_brokers = MagicMock()
    mock_interactive_brokers.reqOpenOrdersAsync = AsyncMock()
    mock_interactive_brokers.reqCompletedOrdersAsync = AsyncMock()
    mock_interactive_brokers.openTrades.return_value = [mock_trade_child]
    mock_interactive_brokers.trades.return_value = [mock_trade_child]
    mock_interactive_brokers.positions.return_value = []
    mock_interactive_brokers.fills.return_value = []

    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock(return_value=True)
    mock_notifier.send_message = AsyncMock(return_value=True)
    mock_queue = asyncio.Queue()
    mock_trigger_settlement = AsyncMock()

    await run_recovery(
        database_connection=db,
        interactive_brokers_session=mock_interactive_brokers,
        queue=mock_queue,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
        config=mock_config,
    )

    async with db.execute("SELECT status FROM orders WHERE order_id = 177") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Filled"

    async with db.execute("SELECT * FROM executions WHERE order_id = 177") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["exec_id"] == "RECOVERED_177"
        assert abs(row["price"] - 115.17) < 0.001
        assert row["qty"] == 21.0

    mock_notifier.send_order_filled.assert_called_once_with(
        symbol="BG",
        bracket_role="ENTRY",
        action="BUY",
        quantity=Decimal("21"),
        execution_price=Decimal("115.17"),
        order_type="LMT",
        order_id=177,
        strategy_name="DipBuyer",
        limit_price=Decimal("115.17"),
        sec_type="STK",
    )


@pytest.mark.asyncio
async def test_recovery_ignores_negative_order_ids(db, mock_config: Config) -> None:
    """
    Prüft, dass run_recovery Orders mit negativer ID (temporäre lokale ID)
    ignoriert/nicht mit TWS abgleicht und sie stattdessen neu einreiht.
    """
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            -1,
            0,
            None,
            "918_TurnoverTiming_0.5_MU",
            "DU123456",
            "ENTRY",
            "MU",
            "STK",
            "SMART",
            "BUY",
            2,
            "LMT",
            1086.72,
            "DAY",
            "TurnoverTiming_0.5",
            "Created",
        ),
    )
    await db.commit()

    mock_trade = MagicMock()
    mock_trade.order.orderId = -1
    mock_trade.order.permId = 0
    mock_trade.orderStatus.status = "PreSubmitted"

    mock_interactive_brokers = MagicMock()
    mock_interactive_brokers.reqOpenOrdersAsync = AsyncMock()
    mock_interactive_brokers.reqCompletedOrdersAsync = AsyncMock()
    mock_interactive_brokers.openTrades.return_value = [mock_trade]
    mock_interactive_brokers.trades.return_value = [mock_trade]
    mock_interactive_brokers.positions.return_value = []

    mock_notifier = MagicMock()
    mock_queue = asyncio.Queue()
    mock_trigger_settlement = AsyncMock()

    await run_recovery(
        database_connection=db,
        interactive_brokers_session=mock_interactive_brokers,
        queue=mock_queue,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
        config=mock_config,
    )

    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = -1"
    ) as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Created"
        assert row["perm_id"] == 0

    assert mock_queue.qsize() == 1
    assert await mock_queue.get() == "918_TurnoverTiming_0.5_MU"


@pytest.mark.asyncio
async def test_recovery_recovers_filled_order_downtime(db, mock_config: Config) -> None:
    """
    Prüft, dass eine Submitted Order, die während der Downtime in TWS gefüllt wurde,
    korrekt auf 'Filled' gesetzt wird, eine Benachrichtigung sendet und das Settlement triggert.
    """
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            180,
            48380420,
            None,
            "895_DipBuyer_XYZ",
            "DU123456",
            "ENTRY",
            "XYZ",
            "STK",
            "SMART",
            "BUY",
            10,
            "LMT",
            50.0,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_trade = MagicMock()
    mock_trade.order.orderId = 180
    mock_trade.order.permId = 48380420
    mock_trade.orderStatus.status = "Filled"

    mock_interactive_brokers = MagicMock()
    mock_interactive_brokers.reqOpenOrdersAsync = AsyncMock()
    mock_interactive_brokers.reqCompletedOrdersAsync = AsyncMock()
    mock_interactive_brokers.openTrades.return_value = []
    mock_interactive_brokers.trades.return_value = [mock_trade]
    mock_interactive_brokers.fills.return_value = []

    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock(return_value=True)
    mock_queue = asyncio.Queue()
    mock_trigger_settlement = AsyncMock()

    await run_recovery(
        database_connection=db,
        interactive_brokers_session=mock_interactive_brokers,
        queue=mock_queue,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
        config=mock_config,
    )

    async with db.execute("SELECT status FROM orders WHERE order_id = 180") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Filled"

    mock_notifier.send_order_filled.assert_called_once_with(
        symbol="XYZ",
        bracket_role="ENTRY",
        action="BUY",
        quantity=Decimal("10"),
        execution_price=Decimal("50.0"),
        order_type="LMT",
        order_id=180,
        strategy_name="DipBuyer",
        limit_price=Decimal("50.0"),
        sec_type="STK",
    )

    await asyncio.sleep(0.1)
    mock_trigger_settlement.assert_called_once_with("895_DipBuyer_XYZ", "DU123456")


@pytest.mark.asyncio
async def test_recovery_cancels_ghost_order(db, mock_config: Config) -> None:
    """Prüft, dass run_recovery Ghost Orders (Submitted in DB, nicht in TWS) storniert."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (999, 111, NULL, 'G_GHOST', 'DU123456', 'ENTRY', 'GHOST', 'STK', 'SMART', 'BUY', 10, 'LMT', 50.0, 'DAY', 'DipBuyer', 'Submitted')
        """
    )
    await db.commit()

    mock_interactive_brokers = MagicMock()
    mock_interactive_brokers.reqOpenOrdersAsync = AsyncMock()
    mock_interactive_brokers.reqCompletedOrdersAsync = AsyncMock()
    mock_interactive_brokers.openTrades.return_value = []
    mock_interactive_brokers.trades.return_value = []
    mock_interactive_brokers.positions.return_value = []
    mock_interactive_brokers.fills.return_value = []

    mock_notifier = MagicMock()
    mock_notifier.send_message = AsyncMock(return_value=True)

    await run_recovery(
        database_connection=db,
        interactive_brokers_session=mock_interactive_brokers,
        queue=asyncio.Queue(),
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
        config=mock_config,
    )

    async with db.execute("SELECT status FROM orders WHERE order_id = 999") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Cancelled"

    mock_notifier.send_message.assert_called_once()
    assert "GHOST ORDER RECOVERED" in mock_notifier.send_message.call_args[0][0]


@pytest.mark.asyncio
async def test_reconcile_broker_positions_recovers_unassigned_position(db) -> None:
    """
    Prüft, dass reconcile_broker_positions bei einer Diskrepanz zwischen Broker
    und DB synthetische ENTRY-Orders (strategy_name=None) und Executions anlegt.
    """
    mock_position = MagicMock()
    mock_position.account = "DU123456"
    mock_position.contract.symbol = "AKAM"
    mock_position.contract.currency = "USD"
    mock_position.position = 15.0
    mock_position.avgCost = 133.48

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    mock_notifier = MagicMock()
    mock_notifier.send_unassigned_position_recovered = AsyncMock()

    await reconcile_broker_positions(db, mock_ib, mock_notifier)

    async with db.execute(
        "SELECT order_id, trade_group_id, symbol, action, quantity, bracket_role, status, strategy_name FROM orders WHERE symbol = 'AKAM'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["order_id"] < 0
        assert row["trade_group_id"] == "UNASSIGNED_AKAM_DU123456"
        assert row["action"] == "BUY"
        assert row["quantity"] == 15
        assert row["bracket_role"] == "ENTRY"
        assert row["status"] == "Filled"
        assert row["strategy_name"] is None

    async with db.execute(
        "SELECT exec_id, order_id, price, qty, currency FROM executions WHERE order_id = ?",
        (row["order_id"],),
    ) as cursor:
        exec_row = await cursor.fetchone()
        assert exec_row is not None
        assert exec_row["exec_id"] == f"RECOVERED_POS_AKAM_{abs(row['order_id'])}"
        assert Decimal(str(exec_row["price"])) == Decimal("133.48")
        assert Decimal(str(exec_row["qty"])) == Decimal("15.0")
        assert exec_row["currency"] == "USD"

    mock_notifier.send_unassigned_position_recovered.assert_called_once_with(
        symbol="AKAM",
        quantity=Decimal("15"),
        avg_cost=Decimal("133.48"),
        account_id="DU123456",
    )


@pytest.mark.asyncio
async def test_reconcile_broker_positions_skips_when_synced(db) -> None:
    """
    Prüft, dass reconcile_broker_positions keine neuen Orders/Executions anlegt,
    wenn die DB-Stückzahl bereits exakt mit dem Broker übereinstimmt.
    """
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (100, 'TG_ALAB', 'DU123456', 'ENTRY', 'ALAB', 'STK', 'SMART', 'BUY', 10, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('EXEC_ALAB_1', 100, '400.00', '10.0', '0.0', 'USD', '2026-08-01')
        """
    )
    await db.commit()

    mock_position = MagicMock()
    mock_position.account = "DU123456"
    mock_position.contract.symbol = "ALAB"
    mock_position.contract.currency = "USD"
    mock_position.position = 10.0
    mock_position.avgCost = 400.00

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    mock_notifier = MagicMock()
    mock_notifier.send_unassigned_position_recovered = AsyncMock()

    await reconcile_broker_positions(db, mock_ib, mock_notifier)

    async with db.execute(
        "SELECT COUNT(*) as count FROM orders WHERE symbol = 'ALAB'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["count"] == 1

    mock_notifier.send_unassigned_position_recovered.assert_not_called()


@pytest.mark.asyncio
async def test_fetch_orders_timeouts() -> None:
    """Verifies fetch_active_orders and fetch_completed_orders catch TimeoutError gracefully."""
    from app.trading.recovery import fetch_active_orders, fetch_completed_orders

    mock_ib = MagicMock()
    mock_ib.reqOpenOrdersAsync.side_effect = asyncio.TimeoutError
    mock_ib.reqCompletedOrdersAsync.side_effect = asyncio.TimeoutError

    # Should catch TimeoutError without raising
    await fetch_active_orders(mock_ib, timeout_seconds=0.01)
    await fetch_completed_orders(mock_ib, timeout_seconds=0.01)


@pytest.mark.asyncio
async def test_recover_created_order_variants(db) -> None:
    """Verifies _recover_created_order handles active TWS orders and never-sent orders."""
    from app.core.models import OrderRow
    from app.trading.recovery import _recover_created_order

    # Insert Created order
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (500, 'TG_CREATED', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Created')
        """
    )
    await db.commit()

    order_row = OrderRow(
        order_id=500,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_CREATED",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="LMT",
        target_price=Decimal("150.0"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )

    # 1. Active in TWS (Mid-crash recovery)
    mock_trade = MagicMock()
    mock_trade.order.permId = 98765
    mock_trade.orderStatus.status = "PreSubmitted"

    requeue_set: set[str] = set()
    await _recover_created_order(db, order_row, mock_trade, requeue_set)

    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 500"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "PreSubmitted"
        assert row["perm_id"] == 98765

    # 2. Not active in TWS (Re-queueing)
    requeue_set.clear()
    await _recover_created_order(db, order_row, None, requeue_set)
    assert "TG_CREATED" in requeue_set


@pytest.mark.asyncio
async def test_save_missing_executions_with_fills_and_db_errors(db) -> None:
    """Verifies _save_missing_executions saves TWS fills and handles fallback errors."""
    from app.core.models import OrderRow
    from app.trading.recovery import _save_missing_executions

    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (600, 'TG_FILLS', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Filled')
        """
    )
    await db.commit()

    order_row = OrderRow(
        order_id=600,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_FILLS",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="LMT",
        target_price=Decimal("150.0"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Filled",
    )

    # 1. Fill found with commission report
    mock_fill = MagicMock()
    mock_fill.execution.orderId = 600
    mock_fill.execution.execId = "EXEC_FOUND_600"
    mock_fill.execution.price = 150.0
    mock_fill.execution.shares = 10.0
    mock_fill.contract.currency = "USD"
    mock_fill.execution.time = "2026-08-11T12:00:00+00:00"
    mock_fill.commissionReport.commission = 1.0

    mock_ib = MagicMock()
    mock_ib.fills.return_value = [mock_fill]

    await _save_missing_executions(db, order_row, mock_ib)

    async with db.execute(
        "SELECT * FROM executions WHERE exec_id = 'EXEC_FOUND_600'"
    ) as cursor:
        exec_row = await cursor.fetchone()
        assert exec_row is not None
        assert Decimal(str(exec_row["price"])) == Decimal("150.0")

    # 2. Fill found but insert raises exception
    mock_db_fill_err = AsyncMock()
    mock_db_fill_err.execute.side_effect = RuntimeError("DB Insert Fill Error")
    # Should catch error gracefully when saving found fill
    await _save_missing_executions(mock_db_fill_err, order_row, mock_ib)

    # 3. Fallback error handling test
    mock_db_err = AsyncMock()
    mock_db_err.execute.side_effect = RuntimeError("DB Lock Error")
    mock_ib_no_fills = MagicMock()
    mock_ib_no_fills.fills.return_value = []

    # Should catch error gracefully when saving fallback execution
    await _save_missing_executions(mock_db_err, order_row, mock_ib_no_fills)


@pytest.mark.asyncio
async def test_reconcile_orders_created_status_and_has_live_position(db) -> None:
    """Verifies _reconcile_orders handles Created orders and _has_live_position matches symbol & account."""
    from app.core.models import OrderRow
    from app.trading.recovery import _get_live_net_position_qty, _reconcile_orders

    # 1. Test _get_live_net_position_qty
    pos_match = MagicMock()
    pos_match.account = "A1"
    pos_match.contract.symbol = "AAPL.DE"
    pos_match.position = 10.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [pos_match]
    assert _get_live_net_position_qty(mock_ib, "A1", "AAPL") == Decimal("10.0")
    assert _get_live_net_position_qty(mock_ib, "A1", "MSFT") == Decimal("0.0")

    # 2. Test _reconcile_orders with Created order (triggers lines 175-176)
    order_created = OrderRow(
        order_id=700,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_REC_CREATED",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="LMT",
        target_price=Decimal("150.0"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )

    requeue = await _reconcile_orders(
        database_connection=db,
        local_orders=[order_created],
        tws_active_orders={},
        tws_completed_orders={},
        interactive_brokers_session=mock_ib,
        notifier=MagicMock(),
        trigger_settlement_callback=AsyncMock(),
    )
    assert "TG_REC_CREATED" in requeue


@pytest.mark.asyncio
async def test_reconcile_broker_positions_skips_negative_qty_and_decrements_temp_id(
    db,
) -> None:
    """Verifies reconcile_broker_positions skips zero/negative positions and get_next_temp_id decrements properly."""
    from app.core.db import get_next_temp_id
    from app.trading.recovery import reconcile_broker_positions

    # Insert existing negative order_id
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (-5, 'TG_NEG', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'MKT', 'Filled')
        """
    )
    await db.commit()

    next_id = await get_next_temp_id(db)
    assert next_id == -6

    # Position with 0 quantity
    mock_position = MagicMock()
    mock_position.position = 0.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]
    mock_notifier = MagicMock()

    await reconcile_broker_positions(db, mock_ib, mock_notifier)
    mock_notifier.send_unassigned_position_recovered.assert_not_called()


@pytest.mark.asyncio
async def test_run_recovery_skips_when_disconnected(mock_config: Config) -> None:
    """Verifies run_recovery returns early without fetching orders if session is disconnected."""
    mock_db = AsyncMock()
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = False
    mock_queue = MagicMock()
    mock_notifier = MagicMock()
    mock_trigger = AsyncMock()

    with patch("app.trading.recovery.fetch_active_orders") as mock_fetch:
        await run_recovery(
            mock_db, mock_ib, mock_queue, mock_notifier, mock_trigger, mock_config
        )
        mock_fetch.assert_not_called()


@pytest.mark.asyncio
async def test_reconcile_broker_positions_detects_deficit_and_cancels_child_orders(
    db,
) -> None:
    """Verifies that reconcile_broker_positions detects deficit (broker_qty < db_qty), cancels child orders, creates synthetic EXIT, and alerts."""
    from app.trading.recovery import reconcile_broker_positions

    # 1. DB-Zustand: Offene Position durch gefüllten Entry
    await db.execute(
        """
        INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
        VALUES (100, 1001, NULL, 'TG_LIQ_MNQ', 'U12345', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'MKT', '21000.0', 'GTC', 'TwoPercent', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('EXEC_ENTRY_100', 100, '21000.0', '1.0', '1.50', 'USD', '2026-09-28T15:00:00+00:00')
        """
    )
    # Aktive Child Stop-Loss Order
    await db.execute(
        """
        INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
        VALUES (101, 1002, 100, 'TG_LIQ_MNQ', 'U12345', 'SL', 'MNQZ6', 'FUT', 'CME', 'SELL', 1, 'STP', '20800.0', 'GTC', 'TwoPercent', 'PreSubmitted')
        """
    )
    await db.commit()

    # 2. Broker-Zustand: Hält AAPL, aber MNQZ6 ist weg (Position = 0 / Liquidiert)
    mock_pos_other = MagicMock()
    mock_pos_other.position = 10.0
    mock_pos_other.contract.secType = "STK"
    mock_pos_other.contract.symbol = "AAPL"
    mock_pos_other.contract.localSymbol = "AAPL"
    mock_pos_other.contract.currency = "USD"
    mock_pos_other.account = "U12345"
    mock_pos_other.avgCost = 150.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos_other]
    mock_ib.cancelOrder = MagicMock()
    mock_ib.fills.return_value = []

    mock_notifier = MagicMock()
    mock_notifier.send_external_liquidation_alert = AsyncMock(return_value=True)
    mock_trigger_settlement = AsyncMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
    )

    # Verifikation: Child-Order 101 storniert bei TWS
    mock_ib.cancelOrder.assert_called_once()
    cancelled_ib_order = mock_ib.cancelOrder.call_args[0][0]
    assert cancelled_ib_order.orderId == 101

    # Verifikation: Child-Order 101 in DB auf Cancelled
    async with db.execute("SELECT status FROM orders WHERE order_id = 101") as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "Cancelled"

    # Verifikation: Synthetische EXIT Order ohne Fake-Preis angelegt, keine Fake-Execution
    async with db.execute(
        "SELECT order_id, bracket_role, status, quantity, action, target_price FROM orders WHERE trade_group_id = 'TG_LIQ_MNQ' AND bracket_role = 'EXIT'"
    ) as cursor:
        exit_order = await cursor.fetchone()
        assert exit_order is not None
        assert exit_order["status"] == "Filled"
        assert exit_order["action"] == "SELL"
        assert exit_order["quantity"] == 1
        assert exit_order["target_price"] is None

    async with db.execute(
        "SELECT COUNT(*) FROM executions WHERE order_id = ?",
        (exit_order["order_id"],),
    ) as cursor:
        exec_count = (await cursor.fetchone())[0]
        assert exec_count == 0

    # Verifikation: Ohne TWS-Fill kein vorschnelles Settlement, stattdessen Pending-Flex-Hinweis
    mock_trigger_settlement.assert_not_called()
    mock_notifier.send_external_liquidation_alert.assert_called_once()
    kwargs = mock_notifier.send_external_liquidation_alert.call_args[1]
    assert kwargs["symbol"] == "MNQZ6"
    assert kwargs["quantity"] == Decimal("1.0")
    assert kwargs["trade_group_id"] == "TG_LIQ_MNQ"
    assert kwargs["cancelled_child_orders_count"] == 1
    assert kwargs["pending_flex_settlement"] is True


@pytest.mark.parametrize(
    ("sec_type", "raw_exchange", "expected_db_exchange"),
    [
        ("STK", "NASDAQ", "SMART"),
        ("STK", "NYSE", "SMART"),
        ("STK", "ARCA", "SMART"),
        ("STK", "BATS", "SMART"),
        ("STK", "SMART", "SMART"),
        ("STK", "", "SMART"),
        ("FUT", "CME", "CME"),
        ("FUT", "NYMEX", "NYMEX"),
        ("FUT", "", "CME"),
    ],
)
@pytest.mark.asyncio
async def test_reconcile_broker_positions_handles_various_exchanges(
    db, sec_type: str, raw_exchange: str, expected_db_exchange: str
) -> None:
    """Verifies that reconcile_broker_positions accepts and normalizes various broker exchange names."""
    symbol = "TESTSEC" if sec_type == "STK" else "TESTFUT6"
    mock_pos = MagicMock()
    mock_pos.position = 10.0
    mock_pos.contract.secType = sec_type
    mock_pos.contract.exchange = raw_exchange
    mock_pos.contract.symbol = symbol
    mock_pos.contract.localSymbol = symbol
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U_TEST_EXCHANGE"
    mock_pos.avgCost = 50.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()
    mock_notifier.send_unassigned_position_alert = AsyncMock(return_value=True)

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # Verifikation: Order wurde erfolgreich angelegt mit normalisierter Exchange
    async with db.execute(
        "SELECT exchange, sec_type, quantity, status FROM orders WHERE symbol = ?",
        (symbol,),
    ) as cursor:
        order = await cursor.fetchone()
        assert order is not None
        assert order["exchange"] == expected_db_exchange
        assert order["quantity"] == 10
        assert order["status"] == "Filled"


@pytest.mark.asyncio
async def test_reconcile_broker_positions_refuses_recovery_when_net_db_qty_is_negative(
    db,
) -> None:
    """Verifies that reconcile_broker_positions blocks recovery for equities with negative net quantities in DB."""
    # 1. Erstelle einen unplausiblen negativen Netto-Bestand (SELL 10 ohne vorherigen BUY)
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (-999, 'TG_CORRUPT', 'U12345', 'EXIT', 'CORRUPT_STK', 'STK', 'SMART', 'SELL', 10, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_CORRUPT_1', -999, 100.0, 10.0, 'USD', '2026-09-30 08:00:00')
        """
    )
    await db.commit()

    # 2. Broker meldet realen Bestand von 5 Stück
    mock_pos = MagicMock()
    mock_pos.position = 5.0
    mock_pos.contract.secType = "STK"
    mock_pos.contract.exchange = "NASDAQ"
    mock_pos.contract.symbol = "CORRUPT_STK"
    mock_pos.contract.localSymbol = "CORRUPT_STK"
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U12345"
    mock_pos.avgCost = 100.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # 3. Verifikation: Es darf KEINE synthetische Order angelegt worden sein
    async with db.execute(
        "SELECT COUNT(*) as count FROM orders WHERE symbol = 'CORRUPT_STK' AND action = 'BUY'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["count"] == 0


@pytest.mark.asyncio
async def test_reconcile_broker_positions_excludes_settled_trades(db) -> None:
    """Verifies that reconcile_broker_positions excludes already settled trades from DB net positions."""
    # 1. Altes, abgerechnetes Trade-Group mit historischem SELL-Exit
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (-100, 'TG_SETTLED_QQQ', 'U19605236', 'EXIT', 'MNQZ6', 'FUT', 'CME', 'SELL', 1, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_OLD_EXIT', -100, 31000.0, 1.0, 'USD', '2026-09-29 08:00:00')
        """
    )
    await db.execute(
        """
        INSERT INTO trades_settlement (account_id, trade_group_id, avg_entry_price, avg_exit_price, price_diff_slippage, total_commissions, net_pnl)
        VALUES ('U19605236', 'TG_SETTLED_QQQ', '30900.0', '31000.0', '0.0', '1.5', '200.0')
        """
    )

    # 2. Neuer, aktiver offener Trade mit ENTRY BUY 1
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (1871, 'TG_ACTIVE_QQQ', 'U19605236', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_NEW_ENTRY', 1871, 31167.5, 1.0, 'USD', '2026-10-09 15:30:00')
        """
    )
    await db.commit()

    # 3. Broker meldet realen Bestand von 1 Kontrakt
    mock_pos = MagicMock()
    mock_pos.position = 1.0
    mock_pos.contract.secType = "FUT"
    mock_pos.contract.exchange = "CME"
    mock_pos.contract.symbol = "MNQ"
    mock_pos.contract.localSymbol = "MNQZ6"
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U19605236"
    mock_pos.avgCost = 62336.25

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # 4. Verifikation: Keine synthetische Recovery-Order darf angelegt worden sein
    async with db.execute(
        "SELECT COUNT(*) as count FROM orders WHERE trade_group_id LIKE 'UNASSIGNED_%'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["count"] == 0


@pytest.mark.asyncio
async def test_reconcile_broker_positions_refuses_recovery_when_net_db_qty_is_negative_for_futures(
    db,
) -> None:
    """Verifies that reconcile_broker_positions blocks recovery for futures with negative net quantities in DB."""
    # 1. Erstelle unplausiblen negativen Netto-Bestand für einen Future
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (-200, 'TG_CORRUPT_FUT', 'U19605236', 'EXIT', 'MNQZ6', 'FUT', 'CME', 'SELL', 3, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_CORRUPT_FUT', -200, 31000.0, 3.0, 'USD', '2026-10-09 10:00:00')
        """
    )
    await db.commit()

    # 2. Broker meldet realen Bestand von 1 Kontrakt
    mock_pos = MagicMock()
    mock_pos.position = 1.0
    mock_pos.contract.secType = "FUT"
    mock_pos.contract.exchange = "CME"
    mock_pos.contract.symbol = "MNQ"
    mock_pos.contract.localSymbol = "MNQZ6"
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U19605236"
    mock_pos.avgCost = 62336.25

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # 3. Verifikation: Es darf KEINE künstliche Recovery-Order angelegt werden
    async with db.execute(
        "SELECT COUNT(*) as count FROM orders WHERE trade_group_id LIKE 'UNASSIGNED_%'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["count"] == 0


@pytest.mark.asyncio
async def test_reconcile_broker_positions_ignores_executions_from_cancelled_entry_groups(
    db,
) -> None:
    """Verifies that an old group with cancelled entry and orphan exit executions does not poison active trades."""
    # 1. Altes Trade-Group (z. B. TG_1505) mit storniertem Entry, aber verwaisten Exit-Fills
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (1524, '1505_BounceBandit_QQQ', 'U19605236', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'MKT', 'Cancelled')
        """
    )
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (-6, '1505_BounceBandit_QQQ', 'U19605236', 'EXIT', 'MNQZ6', 'FUT', 'CME', 'SELL', 1, 'LOC', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_ORPHAN_1505', -6, 20500.0, 1.0, 'USD', '2026-09-16 10:00:00')
        """
    )

    # 2. Aktives gesundes Trade-Group (z. B. TG_1633) mit gefülltem Entry
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (1921, '1633_BounceBandit_QQQ', 'U19605236', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'MKT', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_ACTIVE_1921', 1921, 20600.0, 1.0, 'USD', '2026-10-14 10:00:00')
        """
    )
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (1949, '1633_BounceBandit_QQQ', 'U19605236', 'EXIT', 'MNQZ6', 'FUT', 'CME', 'SELL', 1, 'LOC', 'PreSubmitted')
        """
    )
    await db.commit()

    # 3. Broker meldet realen Bestand von 1.0 Kontrakt (entspricht exakt Gruppe 1633)
    mock_pos = MagicMock()
    mock_pos.position = 1.0
    mock_pos.contract.secType = "FUT"
    mock_pos.contract.exchange = "CME"
    mock_pos.contract.symbol = "MNQ"
    mock_pos.contract.localSymbol = "MNQZ6"
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U19605236"
    mock_pos.avgCost = 41200.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # 4. Verifikation: Keine synthetische Recovery-Order angelegt (Bestand ist 1:1 synchron)
    async with db.execute(
        "SELECT COUNT(*) as count FROM orders WHERE trade_group_id LIKE 'UNASSIGNED_%'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["count"] == 0


@pytest.mark.asyncio
async def test_reconcile_broker_positions_divides_futures_avg_cost_by_multiplier(
    db,
) -> None:
    """Verifies that unassigned futures positions have avgCost divided by multiplier (e.g. 2.0 for MNQ)."""
    # 1. Leere DB für MNQZ6
    # 2. Broker meldet unassigned Position von 1 MNQ mit avgCost = 41000.0 (Indexpunkte 20500 * Mult 2.0)
    mock_pos = MagicMock()
    mock_pos.position = 1.0
    mock_pos.contract.secType = "FUT"
    mock_pos.contract.exchange = "CME"
    mock_pos.contract.symbol = "MNQ"
    mock_pos.contract.localSymbol = "MNQZ6"
    mock_pos.contract.currency = "USD"
    mock_pos.account = "U19605236"
    mock_pos.avgCost = 41000.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_pos]
    mock_notifier = MagicMock()
    mock_notifier.send_unassigned_position_recovered = AsyncMock()

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=AsyncMock(),
    )

    # 3. Verifikation: Synthetische Order und Execution müssen den Preis 20500.0 aufweisen
    async with db.execute(
        "SELECT target_price FROM orders WHERE trade_group_id LIKE 'UNASSIGNED_%' AND symbol = 'MNQZ6'"
    ) as cursor:
        order_row = await cursor.fetchone()
        assert order_row is not None
        assert Decimal(str(order_row["target_price"])) == Decimal("20500.0")

    async with db.execute(
        "SELECT price FROM executions WHERE exec_id LIKE 'RECOVERED_POS_MNQZ6_%'"
    ) as cursor:
        exec_row = await cursor.fetchone()
        assert exec_row is not None
        assert Decimal(str(exec_row["price"])) == Decimal("20500.0")


@pytest.mark.asyncio
async def test_recovery_remaining_error_and_fallback_branches(db) -> None:
    """Deckt fetch_executions, Orphan-Child-Skip, VWAP-Randfälle und CompletedOrders-Fallback ab."""
    from types import SimpleNamespace

    from app.core.models import OrderRow
    from app.trading.recovery import (
        _resolve_external_exit_price,
        _resolve_vwap_from_fills,
        _save_missing_executions,
        fetch_executions,
    )

    # 1. fetch_executions: missing callable, TimeoutError, generic Exception
    await fetch_executions(SimpleNamespace(), timeout_seconds=0.1)  # type: ignore[arg-type]

    ib_timeout = MagicMock()
    ib_timeout.reqExecutionsAsync = AsyncMock(side_effect=TimeoutError("timeout"))
    await fetch_executions(ib_timeout, timeout_seconds=0.1)

    ib_err = MagicMock()
    ib_err.reqExecutionsAsync = AsyncMock(side_effect=RuntimeError("boom"))
    await fetch_executions(ib_err, timeout_seconds=0.1)

    # 2. _recover_order_executions skips orphan SL/TP child when ENTRY is Cancelled
    await db.execute(
        """
        INSERT INTO orders (
            order_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, status
        ) VALUES
            (8101, NULL, 'TG_ORPHAN', 'U1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Cancelled'),
            (8102, 8101, 'TG_ORPHAN', 'U1', 'SL', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'STP', 'Submitted')
        """
    )
    await db.commit()
    orphan_child = OrderRow(
        order_id=8102,
        perm_id=None,
        parent_id=8101,
        trade_group_id="TG_ORPHAN",
        account_id="U1",
        bracket_role="SL",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="STP",
        target_price=Decimal("140.0"),
        tif="GTC",
        strategy_name="Test",
        status="Submitted",
    )
    ib_fills = MagicMock()
    ib_fills.fills.side_effect = AssertionError(
        "fills() must not be called for orphan child"
    )
    await _save_missing_executions(db, orphan_child, ib_fills)

    # 3. _resolve_vwap_from_fills skips invalid fills and returns None when total_qty <= 0
    invalid_fill = SimpleNamespace(
        execution=SimpleNamespace(price=0, shares=-5),
        commissionReport=None,
    )
    assert _resolve_vwap_from_fills([invalid_fill]) is None

    # 4. _resolve_external_exit_price: fills() exception -> falls back to tws_completed_orders
    ib_bad_fills = MagicMock()
    ib_bad_fills.fills.side_effect = RuntimeError("fills broken")
    completed_orders = {
        1: SimpleNamespace(contract=None, order=None, orderStatus=None),
        2: SimpleNamespace(
            contract=SimpleNamespace(symbol="AAPL", localSymbol="AAPL"),
            order=SimpleNamespace(action="SELL"),
            orderStatus=SimpleNamespace(status="Cancelled", avgFillPrice=0.0),
        ),
        3: SimpleNamespace(
            contract=SimpleNamespace(symbol="AAPL", localSymbol="AAPL"),
            order=SimpleNamespace(action="BUY"),
            orderStatus=SimpleNamespace(status="Filled", avgFillPrice=150.0),
        ),
        4: SimpleNamespace(
            contract=SimpleNamespace(symbol="AAPL", localSymbol="AAPL"),
            order=SimpleNamespace(action="SELL"),
            orderStatus=SimpleNamespace(status="Filled", avgFillPrice=162.5),
        ),
    }
    resolution = await _resolve_external_exit_price(
        interactive_brokers_session=ib_bad_fills,
        symbol="AAPL",
        entry_action="BUY",
        tws_completed_orders=completed_orders,
    )
    assert resolution.has_verified_fill is True
    assert resolution.price == Decimal("162.5")

    # 5. reconcile_broker_positions survives deficit recovery exception gracefully
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (8201, 88201, NULL, 'TG_DEF_ERR', 'U1', 'ENTRY', 'AMD', 'STK', 'SMART', 'BUY', 10, 'LMT', '100.0', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('EX_8201', 8201, '100.0', '10', '1.0', 'USD', '2026-10-15 14:00:00')
        """
    )
    await db.commit()

    ib_pos = MagicMock()
    ib_pos.positions.return_value = [
        SimpleNamespace(
            account="U1",
            contract=SimpleNamespace(
                symbol="AMD",
                localSymbol="AMD",
                secType="STK",
                exchange="SMART",
                currency="USD",
            ),
            position=0.0,
            avgCost=0.0,
        )
    ]
    with patch(
        "app.trading.recovery._recover_broker_position_deficit",
        new=AsyncMock(side_effect=RuntimeError("simulated deficit error")),
    ):
        await reconcile_broker_positions(
            database_connection=db,
            interactive_brokers_session=ib_pos,
            notifier=MagicMock(),
        )
