# filename: tests/trading/test_callbacks.py
"""Unit tests for TwsCallbacksManager event handlers and execution details."""

import asyncio
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import aiosqlite
import pytest

from app.core.config import AccountConfig, AppConfig, Config, TelegramConfig, TwsConfig
from app.trading.callbacks import (
    TwsCallbacksManager,
    extract_unassigned_execution_details,
    handle_unassigned_execution,
    is_loc_anomaly_check_warranted,
)
from app.trading.error_codes import ErrorClass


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
async def test_callbacks_filled_notification(db, mock_config: Config) -> None:
    """Prüft, dass bei Ausführung eine Telegram-Nachricht gesendet und der DB-Status aktualisiert wird."""
    # 1. Test-Order im Status 'Submitted' einfuegen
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
            "G1",
            "A1",
            "ENTRY",
            "AAPL",
            "STK",
            "SMART",
            "BUY",
            100,
            "LMT",
            150.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    # 2. Mocking der Callbacks und Notifier
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock(return_value=True)

    mock_trigger_settlement = AsyncMock()
    mock_handle_retriable_error = AsyncMock()
    mock_run_recovery = AsyncMock()
    mock_run_reconnect = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=mock_trigger_settlement,
        handle_retriable_error_callback=mock_handle_retriable_error,
        run_recovery_callback=mock_run_recovery,
        run_reconnect_callback=mock_run_reconnect,
    )

    try:
        # 3. Statusänderung zu 'Filled' verarbeiten
        await manager._process_status_change(
            order_id=42, mapped_status="Filled", permanent_id=9876
        )
    finally:
        db.close = original_close

    # 4. Assertions
    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 42"
    ) as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Filled"
        assert row["perm_id"] == 9876

    mock_notifier.send_order_filled.assert_called_once()
    kwargs = mock_notifier.send_order_filled.call_args[1]
    assert kwargs["symbol"] == "AAPL"
    assert kwargs["action"] == "BUY"
    assert kwargs["quantity"] == 100
    assert kwargs["execution_price"] == 150.00

    mock_trigger_settlement.assert_not_called()


@pytest.mark.asyncio
async def test_callbacks_exit_settlement_trigger(db, mock_config: Config) -> None:
    """Prüft, dass bei Ausführung einer Exit-Order (TP) das Settlement getriggert wird."""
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
            "G1",
            "A1",
            "ENTRY",
            "AAPL",
            "STK",
            "SMART",
            "BUY",
            100,
            "LMT",
            150.00,
            "DAY",
            "DipBuyer",
            "Filled",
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
            43,
            0,
            42,
            "G1",
            "A1",
            "TP",
            "AAPL",
            "STK",
            "SMART",
            "SELL",
            100,
            "LMT",
            155.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock(return_value=True)

    mock_trigger_settlement = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=mock_trigger_settlement,
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        await manager._process_status_change(
            order_id=43, mapped_status="Filled", permanent_id=9877
        )
    finally:
        db.close = original_close

    mock_notifier.send_order_filled.assert_called_once()
    mock_trigger_settlement.assert_called_once_with("G1", "A1")


@pytest.mark.asyncio
async def test_loc_order_cancel_not_near_close(db, mock_config: Config) -> None:
    """Prüft, dass bei einer LOC-Order, die weit vor Marktschluss storniert wird, keine Preisprüfung erfolgt."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            44,
            0,
            None,
            "G2",
            "A1",
            "EXIT",
            "AMAT",
            "STK",
            "SMART",
            "SELL",
            10,
            "LOC",
            100.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    mock_now = datetime(2026, 7, 8, 10, 0, 0, tzinfo=ZoneInfo("America/New_York"))
    with (
        patch("app.trading.callbacks.datetime") as mock_dt,
        patch("app.trading.callbacks.is_past_loc_gtd_cutoff", return_value=False),
    ):
        mock_dt.now.return_value = mock_now

        try:
            await manager._cancel_order_in_db(44, 202, "Order Canceled")
        finally:
            db.close = original_close

    mock_notifier.send_order_failed.assert_called_once()
    mock_notifier.send_loc_execution_anomaly.assert_not_called()


@pytest.mark.asyncio
async def test_loc_order_cancel_anomaly_detected(db, mock_config: Config) -> None:
    """Prüft, dass bei Erreichen des Schlusskurses für eine stornierte LOC (SELL) ein Alarm gesendet wird."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            45,
            0,
            None,
            "G2",
            "A1",
            "EXIT",
            "AMAT",
            "STK",
            "SMART",
            "SELL",
            10,
            "LOC",
            100.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    mock_ib = MagicMock()
    mock_bar = MagicMock()
    mock_bar.close = 105.00
    mock_bar.date = date(2026, 7, 8)
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    mock_now = datetime(2026, 7, 8, 16, 5, 0, tzinfo=ZoneInfo("America/New_York"))

    with patch("app.trading.callbacks.datetime") as mock_dt:
        mock_dt.now.return_value = mock_now
        mock_dt.strptime = datetime.strptime

        try:
            await manager._cancel_order_in_db(45, 202, "Order Canceled")

            with patch("asyncio.sleep", AsyncMock()):
                await manager._check_loc_execution_price(
                    order_id=45,
                    symbol="AMAT",
                    action="SELL",
                    limit_price=Decimal("100.00"),
                    quantity=Decimal("10"),
                )
        finally:
            db.close = original_close

    # Storno-Warnung wird bei Marktschluss (16:05 NY) unterdrueckt, Anomalie-Pruefung laeuft weiterhin
    mock_notifier.send_order_failed.assert_not_called()
    mock_notifier.send_loc_execution_anomaly.assert_called_once_with(
        order_id=45,
        symbol="AMAT",
        action="SELL",
        limit_price=Decimal("100.00"),
        close_price=Decimal("105.00"),
        quantity=Decimal("10"),
    )


@pytest.mark.asyncio
async def test_loc_order_cancel_no_anomaly(db, mock_config: Config) -> None:
    """Prüft, dass kein Alarm gesendet wird, wenn der Limitpreis nicht erreicht wurde."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            46,
            0,
            None,
            "G2",
            "A1",
            "EXIT",
            "AMAT",
            "STK",
            "SMART",
            "SELL",
            10,
            "LOC",
            100.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    mock_ib = MagicMock()
    mock_bar = MagicMock()
    mock_bar.close = 95.00
    mock_bar.date = date(2026, 7, 8)
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    mock_now = datetime(2026, 7, 8, 16, 5, 0, tzinfo=ZoneInfo("America/New_York"))

    with patch("app.trading.callbacks.datetime") as mock_dt:
        mock_dt.now.return_value = mock_now
        mock_dt.strptime = datetime.strptime

        try:
            await manager._cancel_order_in_db(46, 202, "Order Canceled")

            with patch("asyncio.sleep", AsyncMock()):
                await manager._check_loc_execution_price(
                    order_id=46,
                    symbol="AMAT",
                    action="SELL",
                    limit_price=Decimal("100.00"),
                    quantity=Decimal("10"),
                )
        finally:
            db.close = original_close

    # Storno-Warnung wird bei Marktschluss (16:05 NY) unterdrueckt
    mock_notifier.send_order_failed.assert_not_called()
    mock_notifier.send_loc_execution_anomaly.assert_not_called()


@pytest.mark.asyncio
async def test_loc_buy_order_anomaly_detected(db, mock_config: Config) -> None:
    """Prüft, dass bei einer stornierten BUY LOC-Order ein Alarm gesendet wird, wenn der Schlusskurs <= Limitpreis ist."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            47,
            0,
            None,
            "G2",
            "A1",
            "EXIT",
            "AMAT",
            "STK",
            "SMART",
            "BUY",
            10,
            "LOC",
            100.00,
            "DAY",
            "DipBuyer",
            "Submitted",
        ),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    mock_ib = MagicMock()
    mock_bar = MagicMock()
    mock_bar.close = 95.00
    mock_bar.date = date(2026, 7, 8)
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    mock_now = datetime(2026, 7, 8, 16, 5, 0, tzinfo=ZoneInfo("America/New_York"))

    with patch("app.trading.callbacks.datetime") as mock_dt:
        mock_dt.now.return_value = mock_now
        mock_dt.strptime = datetime.strptime

        try:
            with patch("asyncio.sleep", AsyncMock()):
                await manager._check_loc_execution_price(
                    order_id=47,
                    symbol="AMAT",
                    action="BUY",
                    limit_price=Decimal("100.00"),
                    quantity=Decimal("10"),
                )
        finally:
            db.close = original_close

    mock_notifier.send_loc_execution_anomaly.assert_called_once_with(
        order_id=47,
        symbol="AMAT",
        action="BUY",
        limit_price=Decimal("100.00"),
        close_price=Decimal("95.00"),
        quantity=Decimal("10"),
    )


@pytest.mark.asyncio
async def test_update_commission_retries_and_succeeds_on_later_attempt(
    tmp_path: Path,
) -> None:
    """Verifies that _update_commission retries when the execution row is created after latency delay."""
    db_file = tmp_path / "test_trading.db"
    async with aiosqlite.connect(db_file) as init_db:
        await init_db.execute(
            "CREATE TABLE executions (exec_id TEXT PRIMARY KEY, commission TEXT, currency TEXT)"
        )
        await init_db.execute("INSERT INTO executions (exec_id) VALUES ('EXEC-101')")
        await init_db.commit()

    async def db_factory() -> aiosqlite.Connection:
        return await aiosqlite.connect(db_file)

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=AsyncMock(),
        config=MagicMock(),
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    await manager._update_commission("EXEC-101", Decimal("2.50"), "USD")

    async with aiosqlite.connect(db_file) as db:
        async with db.execute(
            "SELECT commission, currency FROM executions WHERE exec_id = 'EXEC-101'"
        ) as cursor:
            row = await cursor.fetchone()
            assert row is not None
            assert row[0] == "2.50"
            assert row[1] == "USD"


@pytest.mark.asyncio
async def test_update_commission_handles_missing_execution_row_gracefully(
    tmp_path: Path,
) -> None:
    """Verifies that _update_commission logs warning after maximum retries without raising unhandled exception."""
    db_file = tmp_path / "test_trading.db"
    async with aiosqlite.connect(db_file) as init_db:
        await init_db.execute(
            "CREATE TABLE executions (exec_id TEXT PRIMARY KEY, commission TEXT, currency TEXT)"
        )
        await init_db.commit()

    async def db_factory() -> aiosqlite.Connection:
        return await aiosqlite.connect(db_file)

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=AsyncMock(),
        config=MagicMock(),
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    await manager._update_commission("EXEC-NONEXISTENT", Decimal("1.00"), "USD")


def test_extract_unassigned_execution_details() -> None:
    """Verifies that extract_unassigned_execution_details correctly pulls contract and execution fields."""
    mock_trade = MagicMock()
    mock_trade.order.action = "SELL"
    mock_trade.order.account = "DU123456"
    mock_trade.order.orderRef = "Ref123"

    mock_fill = MagicMock()
    mock_fill.contract.symbol = "SLB"
    mock_fill.contract.secType = "STK"
    mock_fill.contract.exchange = "SMART"
    mock_fill.contract.currency = "USD"
    mock_fill.execution.side = "SLD"
    mock_fill.execution.shares = 51.0
    mock_fill.execution.price = 52.42
    mock_fill.execution.acctNumber = "DU123456"
    mock_fill.execution.orderId = -6
    mock_fill.execution.permId = 123456
    mock_fill.execution.execId = "EXEC-999"
    mock_fill.execution.time = "2026-07-24 22:00:03"

    details = extract_unassigned_execution_details(mock_trade, mock_fill)

    assert details["symbol"] == "SLB"
    assert details["sec_type"] == "STK"
    assert details["side"] == "SLD"
    assert details["qty"] == Decimal("51.0")
    assert details["price"] == Decimal("52.42")
    assert details["account_id"] == "DU123456"
    assert details["order_id"] == -6
    assert details["perm_id"] == 123456
    assert details["exec_id"] == "EXEC-999"

    handled = handle_unassigned_execution(mock_trade, mock_fill)
    assert handled["symbol"] == "SLB"


def test_register_all_connects_all_events(mock_config: Config) -> None:
    """Verifies register_all connects handlers to all IB event signals."""
    mock_ib = MagicMock()
    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=mock_ib,
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    manager.register_all()

    mock_ib.connectedEvent.connect.assert_called_once_with(manager.on_connected)
    mock_ib.orderStatusEvent.connect.assert_called_once_with(manager.on_order_status)
    mock_ib.execDetailsEvent.connect.assert_called_once_with(manager.on_exec_details)
    mock_ib.commissionReportEvent.connect.assert_called_once_with(
        manager.on_commission_report
    )
    mock_ib.errorEvent.connect.assert_called_once_with(manager.on_error)
    mock_ib.disconnectedEvent.connect.assert_called_once_with(manager.on_disconnected)


@pytest.mark.asyncio
async def test_update_order_status_db_ignores_terminal_state(
    db, mock_config: Config
) -> None:
    """Verifies that terminal states (Filled, Cancelled) cannot be overwritten."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (10, 100, NULL, 'G1', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'DAY', 'S1', 'Filled')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    original_close = db.close
    db.close = AsyncMock()
    try:
        await manager._update_order_status_db(10, "Cancelled", 200)
    finally:
        db.close = original_close

    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 10"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "Filled"
        assert row["perm_id"] == 100


@pytest.mark.asyncio
async def test_update_order_status_db_ignores_error_status_for_active_order(
    db, mock_config: Config
) -> None:
    """Verifies that an 'Error' status update is ignored for active 'PreSubmitted' orders."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (11, 0, NULL, 'G1', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'DAY', 'S1', 'PreSubmitted')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    original_close = db.close
    db.close = AsyncMock()
    try:
        await manager._update_order_status_db(11, "Error", 555)
    finally:
        db.close = original_close

    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 11"
    ) as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "PreSubmitted"
        assert row["perm_id"] == 555


@pytest.mark.asyncio
async def test_on_exec_details_saves_execution(db, mock_config: Config) -> None:
    """Verifies on_exec_details saves execution row in DB for known order."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (20, 123, NULL, 'G1', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'DAY', 'S1', 'Submitted')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    original_close = db.close
    db.close = AsyncMock()

    mock_trade = MagicMock()
    mock_fill = MagicMock()
    mock_fill.execution.execId = "EXEC-20-1"
    mock_fill.execution.orderId = 20
    mock_fill.execution.price = 150.25
    mock_fill.execution.shares = 10.0
    mock_fill.execution.side = "BOT"
    mock_fill.execution.time = "2026-07-24 15:00:00"
    mock_fill.contract.symbol = "AAPL"
    mock_fill.contract.currency = "USD"

    try:
        await manager._save_execution(
            "EXEC-20-1",
            20,
            Decimal("150.25"),
            Decimal("10.0"),
            "USD",
            "2026-07-24 15:00:00",
            trade=mock_trade,
            fill=mock_fill,
        )
    finally:
        db.close = original_close

    async with db.execute(
        "SELECT exec_id, price, qty FROM executions WHERE exec_id = 'EXEC-20-1'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["exec_id"] == "EXEC-20-1"
        assert Decimal(str(row["price"])) == Decimal("150.25")
        assert Decimal(str(row["qty"])) == Decimal("10.0")


@pytest.mark.asyncio
async def test_save_execution_handles_unassigned_order(db, mock_config: Config) -> None:
    """Verifies _save_execution calls handle_unassigned_execution when order does not exist in DB."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    with patch("app.trading.callbacks.handle_unassigned_execution") as mock_handle:
        mock_trade = MagicMock()
        mock_fill = MagicMock()
        try:
            await manager._save_execution(
                "EXEC-UNASSIGNED",
                999,
                Decimal("100"),
                Decimal("5"),
                "USD",
                None,
                trade=mock_trade,
                fill=mock_fill,
            )
        finally:
            db.close = original_close
        mock_handle.assert_called_once_with(mock_trade, mock_fill)


@pytest.mark.asyncio
async def test_on_error_classifications(mock_config: Config) -> None:
    """Verifies on_error correctly routes different ErrorClasses."""
    mock_recovery = AsyncMock()
    mock_retry = AsyncMock()
    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=mock_retry,
        run_recovery_callback=mock_recovery,
        run_reconnect_callback=AsyncMock(),
    )

    # 1. System info code (-1, 2104) -> ignored
    manager.on_error(-1, 2104, "Market data farm connection is OK")
    await asyncio.sleep(0.01)

    # 2. Broker Connection lost (-1, 1100) -> sends disconnect status alert and sets _broker_connected=False
    mock_notifier.send_broker_connection_status = AsyncMock(return_value=True)
    await manager._process_error(
        -1,
        1100,
        "Connectivity between CapTrader and TWS has been lost.",
        ErrorClass.RETRIABLE,
    )
    await asyncio.sleep(0.01)
    mock_notifier.send_broker_connection_status.assert_called_once_with(
        is_connected=False,
        error_code=1100,
        details="Connectivity between CapTrader and TWS has been lost.",
    )
    assert manager._broker_connected is False

    # Second consecutive 1100 event should be debounced (no second alert sent)
    mock_notifier.send_broker_connection_status.reset_mock()
    await manager._process_error(
        -1,
        1100,
        "Connectivity between CapTrader and TWS has been lost.",
        ErrorClass.RETRIABLE,
    )
    await asyncio.sleep(0.01)
    mock_notifier.send_broker_connection_status.assert_not_called()

    # 3. RECONNECT (1101) -> sends reconnect status alert and triggers recovery
    await manager._process_error(
        -1,
        1101,
        "Connectivity between CapTrader and TWS has been restored.",
        ErrorClass.RECONNECT,
    )
    await asyncio.sleep(0.01)
    mock_notifier.send_broker_connection_status.assert_called_once_with(
        is_connected=True,
        error_code=1101,
        details="Connectivity between CapTrader and TWS has been restored.",
    )
    assert manager._broker_connected is True
    mock_recovery.assert_called_once()

    # Second consecutive 1101 event triggers recovery but debounces alert
    mock_notifier.send_broker_connection_status.reset_mock()
    await manager._process_error(
        -1,
        1101,
        "Connectivity between CapTrader and TWS has been restored.",
        ErrorClass.RECONNECT,
    )
    await asyncio.sleep(0.01)
    mock_notifier.send_broker_connection_status.assert_not_called()
    assert mock_recovery.call_count == 2

    # 4. RETRIABLE with actual order_id (50, 1100) -> calls retry handler
    await manager._process_error(
        50, 1100, "Connectivity between TWS and Server lost", ErrorClass.RETRIABLE
    )
    await asyncio.sleep(0.01)
    mock_retry.assert_called_once_with(50)


@pytest.mark.asyncio
async def test_fail_order_in_db_updates_status_and_notifies(
    db, mock_config: Config
) -> None:
    """Verifies _fail_order_in_db sets status to Error and sends Telegram notification."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (30, 0, NULL, 'G1', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'DAY', 'S1', 'Submitted')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    original_close = db.close
    db.close = AsyncMock()
    try:
        await manager._fail_order_in_db(30, 201, "Order rejected by exchange")
    finally:
        db.close = original_close

    async with db.execute("SELECT status FROM orders WHERE order_id = 30") as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "Error"

    mock_notifier.send_order_failed.assert_called_once_with(
        order_id=30,
        tws_code=201,
        reason="Order rejected by exchange",
        symbol="AAPL",
        bracket_role="ENTRY",
        is_fatal=True,
    )


@pytest.mark.asyncio
async def test_fail_and_cancel_order_in_db_ignores_broadcast_request_id(
    mock_config: Config,
) -> None:
    """Verifies _fail_order_in_db, _cancel_order_in_db, and _process_error ignore request_id <= 0."""
    mock_db_factory = AsyncMock()
    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_order_cancelled = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=mock_db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # 1. Direct _fail_order_in_db with request_id <= 0
    await manager._fail_order_in_db(-1, 2157, "Sec-def connection broken")
    await manager._fail_order_in_db(0, 9999, "Unknown fatal error")
    mock_db_factory.assert_not_called()
    mock_notifier.send_order_failed.assert_not_called()

    # 2. Direct _cancel_order_in_db with request_id <= 0
    await manager._cancel_order_in_db(-1, 202, "Order cancelled")
    await manager._cancel_order_in_db(0, 202, "Order cancelled")
    mock_db_factory.assert_not_called()
    mock_notifier.send_order_cancelled.assert_not_called()

    # 3. _process_error with FATAL and CANCEL for request_id <= 0
    await manager._process_error(-1, 9999, "Fatal error on broadcast", ErrorClass.FATAL)
    await manager._process_error(
        -1, 202, "Cancel error on broadcast", ErrorClass.CANCEL
    )
    mock_db_factory.assert_not_called()
    mock_notifier.send_order_failed.assert_not_called()
    mock_notifier.send_order_cancelled.assert_not_called()


@pytest.mark.asyncio
async def test_is_broker_connected_property(mock_config: Config) -> None:
    """Verifies is_broker_connected reflects WAN broker connection status."""
    mock_notifier = MagicMock()
    mock_notifier.send_broker_connection_status = AsyncMock()
    mock_notifier.send_system_status = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Initial state
    assert manager.is_broker_connected is True

    # 1100 received -> WAN disconnected
    await manager._process_error(-1, 1100, "Connectivity lost", ErrorClass.RETRIABLE)
    assert manager.is_broker_connected is False

    # 1102 received -> WAN restored
    await manager._process_error(
        -1, 1102, "Connectivity restored", ErrorClass.RECONNECT
    )
    assert manager.is_broker_connected is True

    # on_disconnected -> False
    manager.on_disconnected()
    assert manager.is_broker_connected is False

    # on_connected -> True
    manager.on_connected()
    assert manager.is_broker_connected is True


@pytest.mark.asyncio
async def test_on_disconnected_triggers_reconnect(mock_config: Config) -> None:
    """Verifies on_disconnected triggers reconnect callback and sends status notification."""
    mock_reconnect = AsyncMock()
    mock_notifier = MagicMock()
    mock_notifier.send_system_status = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=mock_reconnect,
    )

    manager.on_disconnected()
    await asyncio.sleep(0.02)

    mock_reconnect.assert_called_once()
    mock_notifier.send_system_status.assert_called_once()
    assert manager._broker_connected is False


@pytest.mark.asyncio
async def test_on_order_status_dispatches_task(mock_config: Config) -> None:
    """Verifies on_order_status extracts trade status and creates process task."""
    mock_trade = MagicMock()
    mock_trade.order.orderId = 55
    mock_trade.orderStatus.status = "Filled"
    mock_trade.orderStatus.permId = 888
    mock_trade.orderStatus.avgFillPrice = 120.50
    mock_trade.contract.symbol = "AAPL"
    mock_trade.contract.localSymbol = "AAPL"
    mock_trade.contract.secType = "STK"

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    with patch.object(manager, "_process_status_change", AsyncMock()) as mock_process:
        manager.on_order_status(mock_trade)
        await asyncio.sleep(0.02)
        mock_process.assert_called_once_with(
            55,
            "Filled",
            888,
            avg_fill_price=120.50,
            event_symbol="AAPL",
            event_local_symbol="AAPL",
            event_sec_type="STK",
        )


@pytest.mark.asyncio
async def test_on_exec_details_dispatches_task(mock_config: Config) -> None:
    """Verifies on_exec_details extracts fill attributes and creates save execution task."""
    mock_trade = MagicMock()
    mock_fill = MagicMock()
    mock_fill.execution.execId = "EXEC-55"
    mock_fill.execution.orderId = 55
    mock_fill.execution.price = 100.0
    mock_fill.execution.shares = 5.0
    mock_fill.execution.side = "BOT"
    mock_fill.execution.time = "2026-07-24"
    mock_fill.contract.symbol = "AAPL"
    mock_fill.contract.localSymbol = "AAPL"
    mock_fill.contract.secType = "STK"
    mock_fill.contract.currency = "USD"

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    with patch.object(manager, "_save_execution", AsyncMock()) as mock_save:
        manager.on_exec_details(mock_trade, mock_fill)
        await asyncio.sleep(0.02)
        mock_save.assert_called_once_with(
            "EXEC-55",
            55,
            Decimal("100.0"),
            Decimal("5.0"),
            "USD",
            "2026-07-24",
            symbol="AAPL",
            local_symbol="AAPL",
            sec_type="STK",
            trade=mock_trade,
            fill=mock_fill,
        )


@pytest.mark.asyncio
async def test_on_commission_report_dispatches_task(mock_config: Config) -> None:
    """Verifies on_commission_report parses report and schedules commission update."""
    mock_trade = MagicMock()
    mock_fill = MagicMock()
    mock_fill.execution.execId = "EXEC-55"
    mock_report = MagicMock()
    mock_report.commission = 1.25
    mock_report.currency = "USD"

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    with patch.object(manager, "_update_commission", AsyncMock()) as mock_update:
        manager.on_commission_report(mock_trade, mock_fill, mock_report)
        await asyncio.sleep(0.02)
        mock_update.assert_called_once_with("EXEC-55", Decimal("1.25"), "USD")


@pytest.mark.asyncio
async def test_on_commission_report_deduplicates_identical_reports(
    mock_config: Config,
) -> None:
    """Verifies identical repeated commissionReportEvent calls are skipped without re-updating DB."""
    mock_trade = MagicMock()
    mock_fill = MagicMock()
    mock_fill.execution.execId = "EXEC-DUP-1"
    mock_report = MagicMock()
    mock_report.commission = 1.25
    mock_report.currency = "USD"

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    with patch.object(manager, "_update_commission", AsyncMock()) as mock_update:
        manager.on_commission_report(mock_trade, mock_fill, mock_report)
        manager.on_commission_report(mock_trade, mock_fill, mock_report)
        await asyncio.sleep(0.02)
        mock_update.assert_called_once_with("EXEC-DUP-1", Decimal("1.25"), "USD")

        # Updated commission for the same exec_id must still be processed
        updated_report = MagicMock()
        updated_report.commission = 1.50
        updated_report.currency = "USD"
        manager.on_commission_report(mock_trade, mock_fill, updated_report)
        await asyncio.sleep(0.02)
        assert mock_update.call_count == 2
        mock_update.assert_called_with("EXEC-DUP-1", Decimal("1.5"), "USD")


@pytest.mark.asyncio
async def test_on_commission_report_evicts_cache_when_db_update_fails(
    db, mock_config: Config
) -> None:
    """Verifies a failed commission DB update evicts the cache entry so a later recovery can retry."""
    mock_trade = MagicMock()
    mock_fill = MagicMock()
    mock_fill.execution.execId = "EXEC-MISSING-1"
    mock_report = MagicMock()
    mock_report.commission = 2.0
    mock_report.currency = "USD"

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Prevent db.close() from closing the shared test fixture connection
    with patch.object(db, "close", AsyncMock()):
        manager.on_commission_report(mock_trade, mock_fill, mock_report)
        # Wait for all 5 retry attempts (5 * 0.05s = 0.25s) to exhaust on missing execution row
        await asyncio.sleep(0.35)

    assert "EXEC-MISSING-1" not in manager._seen_commission_reports


@pytest.mark.asyncio
async def test_cancel_order_in_db_updates_and_notifies(db, mock_config: Config) -> None:
    """Verifies _cancel_order_in_db sets status to Cancelled and sends failed order notification."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (60, 0, NULL, 'G1', 'A1', 'ENTRY', 'MSFT', 'STK', 'SMART', 'BUY', 10, 'LMT', 300.0, 'DAY', 'S1', 'Submitted')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    original_close = db.close
    db.close = AsyncMock()
    try:
        with patch.object(
            manager, "_is_cancellation_eod_or_expired", return_value=False
        ):
            await manager._cancel_order_in_db(60, 202, "Order Canceled by User")
    finally:
        db.close = original_close

    async with db.execute("SELECT status FROM orders WHERE order_id = 60") as cursor:
        row = await cursor.fetchone()
        assert row["status"] == "Cancelled"

    mock_notifier.send_order_failed.assert_called_once_with(
        order_id=60,
        tws_code=202,
        reason="Order Canceled by User",
        symbol="MSFT",
        bracket_role="ENTRY",
        is_fatal=False,
    )


@pytest.mark.asyncio
async def test_callbacks_additional_coverage_branches(mock_config: Config) -> None:
    """Verifies error handling, status mappings, commission retries, and LOC verification edge cases."""
    # 1. _update_order_status_db exception handler
    db_err = MagicMock()
    db_err.execute.side_effect = RuntimeError("DB error")
    db_err.close = AsyncMock()

    async def db_factory_err():
        return db_err

    manager = TwsCallbacksManager(
        db_factory=db_factory_err,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    # Should catch exception internally
    await manager._update_order_status_db(100, "PreSubmitted", 999)

    # 2. on_order_status status mappings (PreSubmitted, Cancelled, Inactive, Unknown)
    trade_presubmitted = MagicMock()
    trade_presubmitted.order.orderId = 100
    trade_presubmitted.orderStatus.status = "PreSubmitted"
    trade_presubmitted.orderStatus.permId = 999
    trade_presubmitted.orderStatus.avgFillPrice = 0.0

    trade_inactive = MagicMock()
    trade_inactive.order.orderId = 101
    trade_inactive.orderStatus.status = "Inactive"
    trade_inactive.orderStatus.permId = 111
    trade_inactive.orderStatus.avgFillPrice = 0.0

    trade_unknown = MagicMock()
    trade_unknown.order.orderId = 102
    trade_unknown.orderStatus.status = "FOOBAR"
    trade_unknown.orderStatus.permId = 222
    trade_unknown.orderStatus.avgFillPrice = 0.0

    with patch.object(manager, "_process_status_change", AsyncMock()) as mock_process:
        manager.on_order_status(trade_presubmitted)
        await asyncio.sleep(0.01)
        mock_process.assert_called_with(
            100,
            "PreSubmitted",
            999,
            avg_fill_price=0.0,
            event_symbol=trade_presubmitted.contract.symbol,
            event_local_symbol=trade_presubmitted.contract.localSymbol,
            event_sec_type=trade_presubmitted.contract.secType,
        )

        manager.on_order_status(trade_inactive)
        await asyncio.sleep(0.01)
        mock_process.assert_called_with(
            101,
            "Cancelled",
            111,
            avg_fill_price=0.0,
            event_symbol=trade_inactive.contract.symbol,
            event_local_symbol=trade_inactive.contract.localSymbol,
            event_sec_type=trade_inactive.contract.secType,
        )

        manager.on_order_status(trade_unknown)
        await asyncio.sleep(0.01)
        mock_process.assert_called_with(
            102,
            "Error",
            222,
            avg_fill_price=0.0,
            event_symbol=trade_unknown.contract.symbol,
            event_local_symbol=trade_unknown.contract.localSymbol,
            event_sec_type=trade_unknown.contract.secType,
        )

    # 3. _process_status_change non-filled status return early
    with patch.object(manager, "_update_order_status_db", AsyncMock(return_value=True)):
        await manager._process_status_change(100, "Submitted", 999)

    # 4. _process_status_change missing order_row and exception handler
    db_empty = MagicMock()
    cursor_empty = AsyncMock()
    cursor_empty.fetchone = AsyncMock(return_value=None)
    db_empty.execute.return_value.__aenter__ = AsyncMock(return_value=cursor_empty)
    db_empty.execute.return_value.__aexit__ = AsyncMock(return_value=None)
    db_empty.close = AsyncMock()

    async def db_factory_empty():
        return db_empty

    with patch.object(manager, "_update_order_status_db", AsyncMock(return_value=True)):
        manager.db_factory = db_factory_empty
        await manager._process_status_change(100, "Filled", 999)

        db_err_process = MagicMock()
        db_err_process.execute.side_effect = RuntimeError("Process DB error")
        db_err_process.close = AsyncMock()

        async def db_factory_err_process():
            return db_err_process

        manager.db_factory = db_factory_err_process
        await manager._process_status_change(100, "Filled", 999)

    # 5. _save_execution without trade/fill and exception handler
    manager.db_factory = db_factory_empty
    await manager._save_execution(
        "EXEC_UNASSIGNED", 999, Decimal("10"), Decimal("1"), "USD", "now"
    )

    manager.db_factory = db_factory_err_process
    await manager._save_execution(
        "EXEC_ERR", 999, Decimal("10"), Decimal("1"), "USD", "now"
    )

    # 6. _cancel_order_in_db and _fail_order_in_db exception handlers
    await manager._cancel_order_in_db(999, 202, "Cancel error test")
    await manager._fail_order_in_db(999, 500, "Fatal error test")

    # 7. _update_commission exception retry logic
    db_comm_err = MagicMock()
    db_comm_err.execute.side_effect = RuntimeError("Comm DB error")
    db_comm_err.close = AsyncMock()

    async def db_factory_comm_err():
        return db_comm_err

    manager.db_factory = db_factory_comm_err
    with pytest.raises(RuntimeError):
        await manager._update_commission("EXEC_ERR_COMM", Decimal("1.0"), "USD")


@pytest.mark.asyncio
async def test_on_error_dispatches_and_fail_order(db, mock_config: Config) -> None:
    """Verifies on_error dispatching and _fail_order_in_db token warning handling."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (50, 0, NULL, 'G50', 'A1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'Submitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_recovery = AsyncMock()
    mock_retriable = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=mock_retriable,
        run_recovery_callback=mock_recovery,
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # INFO code
        manager.on_error(-1, 2104, "Market data farm OK")

        # RECONNECT code (1101)
        manager.on_error(-1, 1101, "Connection restored")
        await asyncio.sleep(0.01)
        mock_recovery.assert_called_once()

        # RETRIABLE code (1100)
        manager.on_error(15, 1100, "Connectivity lost")
        await asyncio.sleep(0.01)
        mock_retriable.assert_called_once_with(15)

        # CANCEL code (202)
        with patch.object(manager, "_cancel_order_in_db", AsyncMock()) as mock_cancel:
            manager.on_error(20, 202, "Order cancelled")
            await asyncio.sleep(0.01)
            mock_cancel.assert_called_once_with(20, 202, "Order cancelled")

        # FATAL code (token error string test with <br>)
        await manager._fail_order_in_db(
            50, 504, "VERIFY USING THE TOKEN <br>IN CLIENT PORTAL"
        )
        mock_notifier.send_order_failed.assert_called_once()
        failed_reason = mock_notifier.send_order_failed.call_args[1]["reason"]
        assert "ANMELDUNG/VERIFIZIERUNG ERFORDERLICH" in failed_reason
        assert "<br>" not in failed_reason
        assert "TOKEN IN CLIENT PORTAL" in failed_reason

        # CANCEL code with <br>
        mock_notifier.send_order_failed.reset_mock()
        with patch.object(
            manager, "_is_cancellation_eod_or_expired", return_value=False
        ):
            await manager._cancel_order_in_db(50, 202, "Order cancelled <br>by system")
        mock_notifier.send_order_failed.assert_called_once()
        cancel_reason = mock_notifier.send_order_failed.call_args[1]["reason"]
        assert "<br>" not in cancel_reason
        assert cancel_reason == "Order cancelled by system"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_loc_verification_edge_cases_and_on_disconnected(
    db, mock_config: Config
) -> None:
    """Verifies _verify_loc_cancellation errors/date checks and on_disconnected planned restart."""
    mock_ib = MagicMock()
    mock_notifier = MagicMock()
    mock_notifier.send_system_status = AsyncMock()
    mock_reconnect = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=mock_reconnect,
    )

    try:
        # 1. _is_near_or_after_market_close for .DE symbol
        assert isinstance(manager._is_near_or_after_market_close("SXRV.DE"), bool)

        # 2. _is_bar_from_today helper variants
        ny_today = datetime.now(ZoneInfo("America/New_York")).date()
        ny_now = datetime.now(ZoneInfo("America/New_York"))
        assert manager._is_bar_from_today(ny_today, "AAPL") is True
        assert manager._is_bar_from_today(ny_now, "AAPL") is True
        today_str = ny_now.strftime("%Y%m%d")
        assert manager._is_bar_from_today(today_str, "AAPL") is True
        assert manager._is_bar_from_today("INVALID_DATE", "AAPL") is False
        assert manager._is_bar_from_today(12345, "AAPL") is False

        # 8. _process_error for INFO and FATAL
        await manager._process_error(1, 2104, "Info message", ErrorClass.INFO)

        with patch.object(manager, "_fail_order_in_db", AsyncMock()) as mock_fail:
            await manager._process_error(1, 500, "Fatal error", ErrorClass.FATAL)
            mock_fail.assert_called_once_with(1, 500, "Fatal error")

        # 9. _save_execution with trade and fill for unassigned execution (line 394)
        with patch(
            "app.trading.callbacks.handle_unassigned_execution"
        ) as mock_handle_unassigned:
            await manager._save_execution(
                "EXEC_UNASSIGNED_2",
                9999,
                Decimal("10"),
                Decimal("1"),
                "USD",
                "now",
                trade=MagicMock(),
                fill=MagicMock(),
            )
            mock_handle_unassigned.assert_called_once()

        # 10. LOC verification branches with market_close mocked to True
        with (
            patch.object(manager, "_is_near_or_after_market_close", return_value=True),
            patch("asyncio.sleep", AsyncMock()),
        ):
            # Historical data exception
            mock_ib.reqHistoricalDataAsync = AsyncMock(
                side_effect=RuntimeError("Req failed")
            )
            await manager._check_loc_execution_price(
                1, "AAPL", "BUY", Decimal("150.0"), 10
            )

            # Empty bars
            mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[])
            await manager._check_loc_execution_price(
                1, "AAPL", "BUY", Decimal("150.0"), 10
            )

            # Not today bar
            mock_bar = MagicMock()
            mock_bar.date = "20000101"
            mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])
            await manager._check_loc_execution_price(
                1, "AAPL", "BUY", Decimal("150.0"), 10
            )

            # Exception inside _check_loc_execution_price loop
            with patch.object(
                manager,
                "_is_bar_from_today",
                side_effect=RuntimeError("Bar date check crash"),
            ):
                await manager._check_loc_execution_price(
                    1, "AAPL", "BUY", Decimal("150.0"), 10
                )

        # 4. on_disconnected planned vs unplanned
        with patch("datetime.datetime") as mock_datetime:
            # Planned restart on Sunday at 12:02
            mock_datetime.now.return_value = datetime(2026, 8, 16, 12, 2, 0)
            manager.on_disconnected()
            await asyncio.sleep(0.01)
            mock_notifier.send_system_status.assert_called_with(
                title="GEPLANTER NEUSTART (Gateway wird neu gestartet)",
                emoji="⏳",
                system="IBKR Gateway",
            )

            # Unplanned restart on Tuesday at 12:02 (wrong day)
            mock_notifier.send_system_status.reset_mock()
            mock_datetime.now.return_value = datetime(2026, 8, 11, 12, 2, 0)
            manager.on_disconnected()
            await asyncio.sleep(0.01)
            mock_notifier.send_system_status.assert_called_with(
                title="VERBINDUNGSABBRUCH",
                emoji="🚨",
                system="IBKR Gateway",
            )

            # Unplanned restart on Sunday at 14:00 (wrong time)
            mock_notifier.send_system_status.reset_mock()
            mock_datetime.now.return_value = datetime(2026, 8, 16, 14, 0, 0)
            manager.on_disconnected()
            await asyncio.sleep(0.01)
            mock_notifier.send_system_status.assert_called_with(
                title="VERBINDUNGSABBRUCH",
                emoji="🚨",
                system="IBKR Gateway",
            )
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_callbacks_final_missing_lines(db, mock_config: Config) -> None:
    """Verifies missing order_row in _process_status_change and handle_unassigned_execution call in _save_execution."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # 1. _process_status_change when order_id 88888 does not exist in DB (line 287)
        with patch.object(
            manager, "_update_order_status_db", AsyncMock(return_value=True)
        ):
            await manager._process_status_change(88888, "Filled", 7777)

        # 2. _save_execution when order_id 88888 does not exist in DB
        # Case A: trade and fill provided (line 392)
        mock_trade = MagicMock()
        mock_fill = MagicMock()
        with patch("app.trading.callbacks.handle_unassigned_execution") as mock_handle:
            await manager._save_execution(
                "EXEC_UNASSIGNED_88",
                88888,
                Decimal("10.0"),
                Decimal("1.0"),
                "USD",
                "2026-08-11T12:00:00+00:00",
                trade=mock_trade,
                fill=mock_fill,
            )
            mock_handle.assert_called_once_with(mock_trade, mock_fill)

        # Case B: trade and fill are None (line 394)
        await manager._save_execution(
            "EXEC_UNASSIGNED_89",
            88889,
            Decimal("10.0"),
            Decimal("1.0"),
            "USD",
            "2026-08-11T12:00:00+00:00",
            trade=None,
            fill=None,
        )
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_update_order_status_db_ignores_symbol_mismatch(
    db, mock_config: Config
) -> None:
    """Verifies _update_order_status_db aborts and logs warning if event symbol does not match DB."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Arrange: create TSLA order in DB
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (21, 1001, NULL, 'G1', 'U123', 'ENTRY', 'TSLA', 'STK', 'SMART', 'BUY', 4, 'MKT', NULL, 'DAY', 'Strat', 'PreSubmitted')
            """
        )
        await db.commit()

        # Act: incoming status for MES
        result = await manager._update_order_status_db(
            21, "Filled", 1001, event_symbol="MES", event_sec_type="FUT"
        )

        # Assert: rejected due to symbol mismatch
        assert result is False

        # Verify DB status is unchanged
        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 21"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "PreSubmitted"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_process_status_change_ignores_symbol_mismatch_and_sends_no_alert(
    db, mock_config: Config
) -> None:
    """Verifies _process_status_change sends no Telegram alert and triggers no settlement on symbol mismatch."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock()
    mock_trigger_settlement = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=mock_trigger_settlement,
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Arrange: create TSLA exit order in DB
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (21, 1001, NULL, 'G1', 'U123', 'EXIT', 'TSLA', 'STK', 'SMART', 'SELL', 4, 'MKT', NULL, 'DAY', 'Strat', 'PreSubmitted')
            """
        )
        await db.commit()

        # Act: process status change with symbol mismatch
        await manager._process_status_change(
            21,
            "Filled",
            1001,
            avg_fill_price=7700.25,
            event_symbol="MES",
            event_sec_type="FUT",
        )

        # Assert: no notification and no settlement triggered
        mock_notifier.send_order_filled.assert_not_called()
        mock_trigger_settlement.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_save_execution_ignores_symbol_mismatch(db, mock_config: Config) -> None:
    """Verifies _save_execution does not save execution when symbol mismatches DB order."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Arrange: create TSLA order in DB
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (21, 1001, NULL, 'G1', 'U123', 'ENTRY', 'TSLA', 'STK', 'SMART', 'BUY', 4, 'MKT', NULL, 'DAY', 'Strat', 'PreSubmitted')
            """
        )
        await db.commit()

        mock_trade = MagicMock()
        mock_fill = MagicMock()

        # Act: save execution with mismatched symbol
        with patch("app.trading.callbacks.handle_unassigned_execution") as mock_handle:
            await manager._save_execution(
                "EXEC_MES_1",
                21,
                Decimal("7700.25"),
                Decimal("1.0"),
                "USD",
                "2026-08-31T21:59:00+00:00",
                symbol="MES",
                trade=mock_trade,
                fill=mock_fill,
            )
            mock_handle.assert_called_once_with(mock_trade, mock_fill)

        # Assert: no execution inserted in DB
        async with db.execute(
            "SELECT COUNT(*) as count FROM executions WHERE order_id = 21"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["count"] == 0
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_update_order_status_accepts_normalized_symbol_match_dot_de(
    db, mock_config: Config
) -> None:
    """Verifies _update_order_status accepts status updates when DB symbol has .DE suffix and event has clean symbol."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Arrange: create SXRV.DE exit order in DB
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (1356, 2001, NULL, 'G_SXRV', 'U123', 'EXIT', 'SXRV.DE', 'STK', 'SMART', 'SELL', 5, 'LMT', 145.5, 'DAY', 'TwoPercent', 'Submitted')
            """
        )
        await db.commit()

        # Act: process status update with clean symbol 'SXRV' from TWS
        result = await manager._update_order_status_db(
            1356,
            "Cancelled",
            2001,
            event_symbol="SXRV",
            event_sec_type="STK",
        )

        # Assert: accepted because normalize_symbol('SXRV.DE') == normalize_symbol('SXRV')
        assert result is True

        # Verify DB status is updated to Cancelled
        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 1356"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Cancelled"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_save_execution_accepts_normalized_symbol_match_dot_de(
    db, mock_config: Config
) -> None:
    """Verifies _save_execution persists execution when DB symbol is SXRV.DE and event symbol is SXRV."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Arrange: create SXRV.DE order in DB
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (1356, 2001, NULL, 'G_SXRV', 'U123', 'ENTRY', 'SXRV.DE', 'STK', 'SMART', 'BUY', 5, 'LMT', 145.5, 'DAY', 'TwoPercent', 'Submitted')
            """
        )
        await db.commit()

        # Act: save execution with clean symbol 'SXRV' from TWS
        await manager._save_execution(
            "EXEC_SXRV_1",
            1356,
            Decimal("145.50"),
            Decimal("5"),
            "EUR",
            "2026-09-01T17:46:00+00:00",
            symbol="SXRV",
        )

        # Assert: execution inserted in DB
        async with db.execute(
            "SELECT COUNT(*) as count, price, qty, currency FROM executions WHERE order_id = 1356"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["count"] == 1
            assert Decimal(str(row["price"])) == Decimal("145.50")
            assert Decimal(str(row["qty"])) == Decimal("5")
            assert row["currency"] == "EUR"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_save_execution_accepts_cme_future_root_and_local_symbol(
    db, mock_config: Config
) -> None:
    """Verifies _save_execution persists execution when DB symbol is MNQZ6 and event symbol is MNQ."""
    # Arrange
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (1729, 3001, NULL, 'G_MNQ', 'U19605236', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'LMT', 21500.0, 'DAY', 'TwoPercent', 'Submitted')
            """
        )
        await db.commit()

        # Act: save execution with event symbol 'MNQ' and local_symbol 'MNQZ6'
        await manager._save_execution(
            "EXEC_MNQ_1",
            1729,
            Decimal("21500.00"),
            Decimal("1"),
            "USD",
            "2026-09-28T16:05:45+00:00",
            symbol="MNQ",
            local_symbol="MNQZ6",
            sec_type="FUT",
        )

        # Assert: execution inserted in DB
        async with db.execute(
            "SELECT COUNT(*) as count, price, qty FROM executions WHERE order_id = 1729"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["count"] == 1
            assert Decimal(str(row["price"])) == Decimal("21500.00")
            assert Decimal(str(row["qty"])) == Decimal("1")

        # Act 2: save second execution with event symbol 'MNQ' and local_symbol=None (pure root matching)
        await manager._save_execution(
            "EXEC_MNQ_2",
            1729,
            Decimal("21505.00"),
            Decimal("1"),
            "USD",
            "2026-09-28T16:06:00+00:00",
            symbol="MNQ",
            local_symbol=None,
            sec_type="FUT",
        )

        # Assert: second execution also inserted
        async with db.execute(
            "SELECT COUNT(*) as count FROM executions WHERE order_id = 1729"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["count"] == 2
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_update_order_status_db_accepts_cme_future_root_and_local_symbol(
    db, mock_config: Config
) -> None:
    """Verifies _update_order_status_db accepts status updates with CME root symbol MNQ against DB contract MNQZ6."""
    # Arrange
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status)
            VALUES (1730, 3002, NULL, 'G_MNQ_STATUS', 'U19605236', 'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'LMT', 21500.0, 'DAY', 'TwoPercent', 'Submitted')
            """
        )
        await db.commit()

        # Act: update with event symbol 'MNQ' and local_symbol 'MNQZ6'
        result_with_local = await manager._update_order_status_db(
            1730,
            "PreSubmitted",
            3002,
            event_symbol="MNQ",
            event_sec_type="FUT",
            event_local_symbol="MNQZ6",
        )

        # Assert: update accepted
        assert result_with_local is True
        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 1730"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "PreSubmitted"

        # Act 2: update with event symbol 'MNQ' without local_symbol (root-to-contract matching)
        result_without_local = await manager._update_order_status_db(
            1730,
            "Filled",
            3002,
            event_symbol="MNQ",
            event_sec_type="FUT",
            event_local_symbol=None,
        )

        # Assert: update accepted
        assert result_without_local is True
        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 1730"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Filled"
    finally:
        db.close = original_close


def test_is_event_symbol_mismatch_with_cme_futures() -> None:
    """Verifies _is_event_symbol_mismatch correctly identifies matching and mismatched CME futures."""
    # Matching cases: should return False (no mismatch)
    assert (
        TwsCallbacksManager._is_event_symbol_mismatch(
            event_symbol="MNQ",
            db_symbol="MNQZ6",
            event_sec_type="FUT",
            db_sec_type="FUT",
            order_id=100,
            event_local_symbol="MNQZ6",
        )
        is False
    )
    assert (
        TwsCallbacksManager._is_event_symbol_mismatch(
            event_symbol="MNQ",
            db_symbol="MNQZ6",
            event_sec_type="FUT",
            db_sec_type="FUT",
            order_id=101,
            event_local_symbol=None,
        )
        is False
    )

    # Mismatch cases: should return True (mismatch)
    assert (
        TwsCallbacksManager._is_event_symbol_mismatch(
            event_symbol="AAPL",
            db_symbol="MNQZ6",
            event_sec_type="STK",
            db_sec_type="FUT",
            order_id=102,
            event_local_symbol=None,
        )
        is True
    )
    assert (
        TwsCallbacksManager._is_event_symbol_mismatch(
            event_symbol="MES",
            db_symbol="MNQZ6",
            event_sec_type="FUT",
            db_sec_type="FUT",
            order_id=103,
            event_local_symbol=None,
        )
        is True
    )


@pytest.mark.asyncio
async def test_callbacks_filled_triggers_account_metrics_update(
    db, mock_config: Config
) -> None:
    """Verifiziert, dass beim Status Filled der update_account_metrics_callback aufgerufen wird."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (777, 1001, NULL, 'G777', 'U777', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'DAY', 'S1', 'Submitted')
        """
    )
    await db.commit()

    async def db_factory():
        return db

    mock_metrics_callback = AsyncMock()
    mock_notifier = MagicMock()
    mock_notifier.send_order_filled = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
        update_account_metrics_callback=mock_metrics_callback,
    )

    original_close = db.close
    db.close = AsyncMock()

    try:
        await manager._process_status_change(
            order_id=777,
            mapped_status="Filled",
            permanent_id=1001,
            avg_fill_price=150.0,
        )
        await asyncio.sleep(0.01)
        mock_metrics_callback.assert_called_once_with("U777")
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_on_order_status_validation_error_with_warning_399_suppresses_alert(
    db, mock_config: Config
) -> None:
    """Verifies that ValidationError paired with warning 399 maps to PreSubmitted and sends no alert."""
    # Arrange: Order starts in 'Created' state
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (888, 0, NULL, 'G888', 'ACC1', 'ENTRY', 'NVDA', 'STK', 'SMART', 'BUY', 10, 'LMT', 120.0, 'Created')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Case 1: ValidationError with warning 399
        trade = MagicMock()
        trade.order.orderId = 888
        trade.orderStatus.status = "ValidationError"
        trade.orderStatus.permId = 555888
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "NVDA"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = (
            "Your order will not be placed at the exchange until 09:30 US/Eastern"
        )

        log_399 = MagicMock()
        log_399.errorCode = 399
        log_399.message = (
            "Your order will not be placed at the exchange until 09:30 US/Eastern"
        )
        trade.log = [log_399]

        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        # Assert no error notification sent!
        mock_notifier.send_order_failed.assert_not_called()

        # Assert DB status is PreSubmitted
        async with db.execute(
            "SELECT status, perm_id FROM orders WHERE order_id = 888"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "PreSubmitted"
            assert row["perm_id"] == 555888

        # Case 2: Real ValidationError without 399 (e.g. order 889)
        await db.execute(
            """
            INSERT INTO orders (
                order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
                symbol, sec_type, exchange, action, quantity, order_type, target_price, status
            ) VALUES (889, 0, NULL, 'G889', 'ACC1', 'ENTRY', 'NVDA', 'STK', 'SMART', 'BUY', 10, 'LMT', 120.0, 'Created')
            """
        )
        await db.commit()

        bad_trade = MagicMock()
        bad_trade.order.orderId = 889
        bad_trade.orderStatus.status = "ValidationError"
        bad_trade.orderStatus.permId = 555889
        bad_trade.orderStatus.avgFillPrice = 0.0
        bad_trade.contract.symbol = "NVDA"
        bad_trade.contract.secType = "STK"
        bad_trade.orderStatus.whyHeld = ""
        bad_trade.log = []

        manager.on_order_status(bad_trade)
        await asyncio.sleep(0.05)

        # Assert real error notification IS sent!
        mock_notifier.send_order_failed.assert_called_once()
        assert mock_notifier.send_order_failed.call_args[1]["order_id"] == 889
        assert mock_notifier.send_order_failed.call_args[1]["is_fatal"] is True

        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 889"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Error"

    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_on_order_status_pending_submit_maps_to_submitted(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifiziert, dass PendingSubmit sauber auf Submitted gemappt wird und keinen Fehler auslöst."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (901, 0, NULL, 'G901', 'ACC1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'Created')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        trade = MagicMock()
        trade.order.orderId = 901
        trade.orderStatus.status = "PendingSubmit"
        trade.orderStatus.permId = 777901
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "AAPL"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        trade.log = []

        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        mock_notifier.send_order_failed.assert_not_called()

        async with db.execute(
            "SELECT status, perm_id FROM orders WHERE order_id = 901"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Submitted"
            assert row["perm_id"] == 777901
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_on_order_status_pending_cancel_preserves_active_status(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifiziert, dass PendingCancel als transienter Status anerkannt wird, keine Alarme sendet und den DB-Status nicht beschädigt."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (902, 111902, NULL, 'G902', 'ACC1', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LMT', 155.0, 'Submitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # 1. PendingCancel Event
        trade = MagicMock()
        trade.order.orderId = 902
        trade.orderStatus.status = "PendingCancel"
        trade.orderStatus.permId = 111902
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "AAPL"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        trade.log = []

        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        # Keine Alarme, Status bleibt Submitted (Schutz des CHECK-Constraints)
        mock_notifier.send_order_failed.assert_not_called()

        async with db.execute(
            "SELECT status, perm_id FROM orders WHERE order_id = 902"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Submitted"
            assert row["perm_id"] == 111902

        # 2. Nachfolgendes Cancelled Event
        trade_cancel = MagicMock()
        trade_cancel.order.orderId = 902
        trade_cancel.orderStatus.status = "Cancelled"
        trade_cancel.orderStatus.permId = 111902
        trade_cancel.orderStatus.avgFillPrice = 0.0
        trade_cancel.contract.symbol = "AAPL"
        trade_cancel.contract.secType = "STK"
        trade_cancel.orderStatus.whyHeld = "Expired"
        trade_cancel.log = []

        manager.on_order_status(trade_cancel)
        await asyncio.sleep(0.05)

        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 902"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Cancelled"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_presubmitted_does_not_regress_to_submitted(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifiziert die Status-Monotonie: PreSubmitted darf durch nachfolgendes Submitted/PendingSubmit nicht überschrieben werden."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (903, 222903, NULL, 'G903', 'ACC1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 150.0, 'PreSubmitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Verspätetes 'Submitted'-Event
        trade = MagicMock()
        trade.order.orderId = 903
        trade.orderStatus.status = "Submitted"
        trade.orderStatus.permId = 222903
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "AAPL"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        trade.log = []

        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        async with db.execute(
            "SELECT status, perm_id FROM orders WHERE order_id = 903"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "PreSubmitted"

        # Verspätetes 'PendingSubmit'-Event
        trade.orderStatus.status = "PendingSubmit"
        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 903"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "PreSubmitted"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_gtd_cancellation_at_15_48_suppresses_alert(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifiziert, dass bei Stornierung um 15:48 US/Eastern (GTD-Cutoff) mit leerem TWS-Grund kein Alarm gesendet wird."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (904, 333904, NULL, 'G904', 'ACC1', 'EXIT', 'NBIS', 'STK', 'SMART', 'SELL', 28, 'LMT', 219.33, 'Submitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        with patch.object(manager, "_is_near_or_after_market_close", return_value=True):
            # 1. Error 202 empfangen: 'Order Canceled - reason:'
            manager.on_error(
                request_id=904,
                error_code=202,
                error_string="Order Canceled - reason:",
            )
            await asyncio.sleep(0.05)

            # 2. orderStatus Cancelled empfangen
            trade = MagicMock()
            trade.order.orderId = 904
            trade.orderStatus.status = "Cancelled"
            trade.orderStatus.permId = 333904
            trade.orderStatus.avgFillPrice = 0.0
            trade.contract.symbol = "NBIS"
            trade.contract.secType = "STK"
            trade.orderStatus.whyHeld = ""
            trade.log = []

            manager.on_order_status(trade)
            await asyncio.sleep(0.05)

        # Alarmierung MUSS unterdrückt worden sein!
        mock_notifier.send_order_failed.assert_not_called()

        async with db.execute(
            "SELECT status FROM orders WHERE order_id = 904"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["status"] == "Cancelled"
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_cancelled_exit_with_filled_sibling_suppresses_notification(
    db, mock_config: Config
) -> None:
    """Verifies that an exit order cancellation alert is suppressed when a sibling exit is already Filled."""
    # Arrange
    trade_group_id = "group_oca_test_filled"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (950, ?, 'U12345', 'TP', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'LMT', '225.0', 'Submitted'),
               (951, ?, 'U12345', 'SL', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'STP', '200.0', 'Filled')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Act
        trade = MagicMock()
        trade.order.orderId = 950
        trade.orderStatus.status = "Cancelled"
        trade.orderStatus.permId = 333950
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "NBIS"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        trade.log = []

        manager.on_order_status(trade)
        await asyncio.sleep(0.05)

        # Assert: Notification should be suppressed because sibling 951 is Filled
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_cancelled_exit_without_filled_sibling_sends_notification(
    db, mock_config: Config
) -> None:
    """Verifies that an exit order cancellation alert is sent when no sibling exit is Filled."""
    # Arrange
    trade_group_id = "group_oca_test_unfilled"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (952, ?, 'U12345', 'TP', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'LMT', '225.0', 'Submitted'),
               (953, ?, 'U12345', 'SL', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'STP', '200.0', 'Submitted')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Act
        trade = MagicMock()
        trade.order.orderId = 952
        trade.orderStatus.status = "Cancelled"
        trade.orderStatus.permId = 333952
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "NBIS"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        with patch.object(
            manager, "_is_cancellation_eod_or_expired", return_value=False
        ):
            manager.on_order_status(trade)
            await asyncio.sleep(0.25)

        # Assert: Notification should be sent because sibling 953 is NOT Filled
        mock_notifier.send_order_failed.assert_called_once()
        assert mock_notifier.send_order_failed.call_args.kwargs["order_id"] == 952
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_cancel_error_202_with_filled_sibling_suppresses_notification(
    db, mock_config: Config
) -> None:
    """Verifies that an error 202 cancellation alert is suppressed when a sibling exit is already Filled."""
    # Arrange
    trade_group_id = "group_oca_error_202"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (954, ?, 'U12345', 'TP', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'LMT', '225.0', 'Submitted'),
               (955, ?, 'U12345', 'SL', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'STP', '200.0', 'Filled')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Act
        manager.on_error(
            request_id=954,
            error_code=202,
            error_string="Order Canceled - reason:",
        )
        await asyncio.sleep(0.05)

        # Assert: Notification should be suppressed
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_cancelled_entry_with_filled_sibling_still_sends_notification(
    db, mock_config: Config
) -> None:
    """Verifies that an ENTRY order cancellation alert is sent even if another order is Filled."""
    # Arrange
    trade_group_id = "group_oca_entry"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (956, ?, 'U12345', 'ENTRY', 'NBIS', 'STK', 'SMART', 'BUY', 10, 'LMT', '205.0', 'Submitted'),
               (957, ?, 'U12345', 'TP', 'NBIS', 'STK', 'SMART', 'SELL', 10, 'LMT', '225.0', 'Filled')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Act
        trade = MagicMock()
        trade.order.orderId = 956
        trade.orderStatus.status = "Cancelled"
        trade.orderStatus.permId = 333956
        trade.orderStatus.avgFillPrice = 0.0
        trade.contract.symbol = "NBIS"
        trade.contract.secType = "STK"
        trade.orderStatus.whyHeld = ""
        trade.log = []

        with patch.object(
            manager, "_is_cancellation_eod_or_expired", return_value=False
        ):
            manager.on_order_status(trade)
            await asyncio.sleep(0.05)

        # Assert: Notification should be sent because 956 is ENTRY and sibling 957 is also ENTRY (not SL/TP/EXIT)
        mock_notifier.send_order_failed.assert_called_once()
        assert mock_notifier.send_order_failed.call_args.kwargs["order_id"] == 956
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_has_filled_sibling_in_group_handles_database_exception(
    mock_config: Config,
) -> None:
    """Verifies that database exceptions in _has_filled_sibling_in_group are caught and False is returned."""
    # Arrange
    failing_db = MagicMock()
    failing_db.execute.side_effect = RuntimeError("Database disk failure")
    failing_db.close = AsyncMock()

    async def failing_db_factory():
        return failing_db

    manager = TwsCallbacksManager(
        db_factory=failing_db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Act
    result = await manager._has_filled_sibling_in_group(999)

    # Assert
    assert result is False
    failing_db.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_oca_cancellation_race_condition_suppressed_when_sibling_fills_during_grace_window(
    db, mock_config: Config
) -> None:
    """Verifies that an exit cancellation notification is suppressed when an OCA sibling is filled during the grace window."""
    trade_group_id = "group_oca_race_grace"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (1550, ?, 'U12345', 'SL', 'WDC', 'STK', 'SMART', 'SELL', 10, 'STP', '60.0', 'Submitted'),
               (1551, ?, 'U12345', 'TP', 'WDC', 'STK', 'SMART', 'SELL', 10, 'LMT', '75.0', 'Submitted')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # Act 1: Order 1550 receives Cancelled status while 1551 is still 'Submitted'
        trade_1550 = MagicMock()
        trade_1550.order.orderId = 1550
        trade_1550.orderStatus.status = "Cancelled"
        trade_1550.orderStatus.permId = 4441550
        trade_1550.orderStatus.avgFillPrice = 0.0
        trade_1550.contract.symbol = "WDC"
        trade_1550.contract.secType = "STK"
        trade_1550.orderStatus.whyHeld = ""
        trade_1550.log = []

        manager.on_order_status(trade_1550)

        # Act 2: Simulate sibling 1551 fill completing during the 150ms grace window (at 50ms)
        await asyncio.sleep(0.05)
        await db.execute("UPDATE orders SET status = 'Filled' WHERE order_id = 1551")
        await db.commit()

        # Wait for the grace window (0.15s) to complete
        await asyncio.sleep(0.20)

        # Assert: Notification MUST be suppressed because sibling 1551 was marked Filled during grace window
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_oca_cancellation_suppressed_via_executions_table(
    db, mock_config: Config
) -> None:
    """Verifies that an exit cancellation alert is suppressed when sibling has rows in executions table even if order status is not yet Filled."""
    trade_group_id = "group_oca_exec_table"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (1552, ?, 'U12345', 'SL', 'WDC', 'STK', 'SMART', 'SELL', 10, 'STP', '60.0', 'Submitted'),
               (1553, ?, 'U12345', 'TP', 'WDC', 'STK', 'SMART', 'SELL', 10, 'LMT', '75.0', 'Submitted')
        """,
        (trade_group_id, trade_group_id),
    )
    # Insert execution row for sibling 1553
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency, executed_at)
        VALUES ('EXEC_1553_1', 1553, '75.0', '10.0', 'USD', '2026-09-18 20:46:00')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        trade_1552 = MagicMock()
        trade_1552.order.orderId = 1552
        trade_1552.orderStatus.status = "Cancelled"
        trade_1552.orderStatus.permId = 4441552
        trade_1552.orderStatus.avgFillPrice = 0.0
        trade_1552.contract.symbol = "WDC"
        trade_1552.contract.secType = "STK"
        trade_1552.orderStatus.whyHeld = ""
        trade_1552.log = []

        manager.on_order_status(trade_1552)
        await asyncio.sleep(0.05)

        # Assert: Notification MUST be suppressed immediately via executions table check
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_oca_cancellation_error_202_grace_window_suppressed(
    db, mock_config: Config
) -> None:
    """Verifies that an Error 202 cancellation alert is suppressed when sibling fills during grace window."""
    trade_group_id = "group_oca_error_202_grace"
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES (1554, ?, 'U12345', 'SL', 'WDC', 'STK', 'SMART', 'SELL', 10, 'STP', '60.0', 'Submitted'),
               (1555, ?, 'U12345', 'TP', 'WDC', 'STK', 'SMART', 'SELL', 10, 'LMT', '75.0', 'Submitted')
        """,
        (trade_group_id, trade_group_id),
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        manager.on_error(
            request_id=1554,
            error_code=202,
            error_string="Order Canceled - reason:",
        )

        await asyncio.sleep(0.05)
        await db.execute("UPDATE orders SET status = 'Filled' WHERE order_id = 1555")
        await db.commit()

        await asyncio.sleep(0.20)

        # Assert: Notification MUST be suppressed
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


# =========================================================================
# Tests: LOC Anomaly Check Warranted & Bracket Entry State Verification
# =========================================================================


@pytest.mark.parametrize(
    (
        "order_type",
        "target_price",
        "bracket_role",
        "is_entry_filled",
        "has_filled_sibling",
        "expected_warranted",
    ),
    [
        # Standard valid case: LOC Exit with open position and no sibling filled
        ("LOC", Decimal("150.00"), "EXIT", True, False, True),
        ("LOC", Decimal("150.00"), "TP", True, False, True),
        ("LOC", Decimal("150.00"), "SL", True, False, True),
        # False-Positive prevention 1: Entry was NOT filled (position never opened)
        ("LOC", Decimal("150.00"), "EXIT", False, False, False),
        ("LOC", Decimal("150.00"), "TP", False, False, False),
        ("LOC", Decimal("150.00"), "SL", False, False, False),
        # False-Positive prevention 2: Sibling exit filled (OCA cancellation)
        ("LOC", Decimal("150.00"), "EXIT", True, True, False),
        ("LOC", Decimal("150.00"), "EXIT", False, True, False),
        # Standalone or non-bracket role with LOC: Anomaly check remains active
        ("LOC", Decimal("150.00"), "ENTRY", False, False, True),
        ("LOC", Decimal("150.00"), None, True, False, True),
        # Missing target price: Cannot check limit against close price
        ("LOC", None, "EXIT", True, False, False),
        # Non-LOC orders: Never eligible for LOC check
        ("LMT", Decimal("150.00"), "EXIT", True, False, False),
        ("MKT", None, "EXIT", True, False, False),
        ("STP", Decimal("150.00"), "SL", True, False, False),
        ("", Decimal("150.00"), "EXIT", True, False, False),
        (None, Decimal("150.00"), "EXIT", True, False, False),
    ],
)
def test_is_loc_anomaly_check_warranted_matrix(
    order_type: str | None,
    target_price: Decimal | None,
    bracket_role: str | None,
    is_entry_filled: bool,
    has_filled_sibling: bool,
    expected_warranted: bool,
) -> None:
    """Verifies that LOC anomaly checks are only warranted when strict criteria are satisfied."""
    # Arrange & Act
    result = is_loc_anomaly_check_warranted(
        order_type=order_type,
        target_price=target_price,
        bracket_role=bracket_role,
        is_entry_filled=is_entry_filled,
        has_filled_sibling=has_filled_sibling,
    )

    # Assert
    assert result is expected_warranted


@pytest.mark.asyncio
async def test_check_trade_group_entry_filled_states(db: aiosqlite.Connection) -> None:
    """Verifies entry filled checks for orders table and executions fallback."""
    # Arrange
    # Group 1: Entry filled in orders
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (2001, 'TG_FILLED', 'U1', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Filled')
        """
    )
    # Group 2: Entry cancelled in orders, no executions
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (2002, 'TG_CANCELLED', 'U1', 'ENTRY', 'MSFT', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Cancelled')
        """
    )
    # Group 3: Entry created in orders, no executions
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (2003, 'TG_CREATED', 'U1', 'ENTRY', 'NVDA', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Created')
        """
    )
    # Group 4: Entry cancelled in orders, BUT fill exists in executions table
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES (2004, 'TG_EXEC_FALLBACK', 'U1', 'ENTRY', 'GOOG', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Cancelled')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty)
        VALUES ('EXEC_2004', 2004, 150.0, 10.0)
        """
    )
    await db.commit()

    # Act & Assert
    assert (
        await TwsCallbacksManager._check_trade_group_entry_filled(db, "TG_FILLED")
        is True
    )
    assert (
        await TwsCallbacksManager._check_trade_group_entry_filled(db, "TG_CANCELLED")
        is False
    )
    assert (
        await TwsCallbacksManager._check_trade_group_entry_filled(db, "TG_CREATED")
        is False
    )
    assert (
        await TwsCallbacksManager._check_trade_group_entry_filled(
            db, "TG_EXEC_FALLBACK"
        )
        is True
    )
    assert (
        await TwsCallbacksManager._check_trade_group_entry_filled(db, "TG_NON_EXISTENT")
        is True
    )
    assert await TwsCallbacksManager._check_trade_group_entry_filled(db, "") is True


@pytest.mark.asyncio
async def test_loc_exit_order_cancel_skipped_when_entry_not_filled(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that an anomaly check and alert are suppressed when the bracket ENTRY was not filled."""
    # Arrange
    # Bracket setup with unfulfilled ENTRY and cancelled LOC EXIT
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (3001, 0, NULL, 'TG_UNFILLED_BRACKET', 'A1', 'ENTRY', 'QCOM', 'STK', 'SMART', 'BUY', 35, 'LMT', 185.00, 'DAY', 'DipBuyer', 'Cancelled')
        """
    )
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (3002, 0, 3001, 'TG_UNFILLED_BRACKET', 'A1', 'EXIT', 'QCOM', 'STK', 'SMART', 'SELL', 35, 'LOC', 192.13, 'DAY', 'DipBuyer', 'Submitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    mock_ib = MagicMock()
    mock_bar = MagicMock()
    mock_bar.close = 194.23
    mock_bar.date = date(2026, 7, 8)
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Act
    with (
        patch.object(manager, "_is_near_or_after_market_close", return_value=True),
        patch.object(manager, "_is_bar_from_today", return_value=True),
        patch("asyncio.sleep", AsyncMock()),
    ):
        try:
            await manager._cancel_order_in_db(3002, 202, "Order Canceled")
            await asyncio.gather(
                *[
                    task
                    for task in asyncio.all_tasks()
                    if task is not asyncio.current_task()
                ]
            )
        finally:
            db.close = original_close

    # Assert: Both cancellation alarm (EOD) and LOC anomaly alarm must be suppressed
    mock_notifier.send_order_failed.assert_not_called()
    mock_notifier.send_loc_execution_anomaly.assert_not_called()
    mock_ib.reqHistoricalDataAsync.assert_not_called()


@pytest.mark.asyncio
async def test_loc_exit_order_cancel_triggers_anomaly_when_entry_was_filled(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that an anomaly check IS triggered when the bracket ENTRY was actually filled."""
    # Arrange
    # Bracket setup with filled ENTRY and cancelled LOC EXIT
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (3101, 0, NULL, 'TG_FILLED_BRACKET', 'A1', 'ENTRY', 'QCOM', 'STK', 'SMART', 'BUY', 35, 'LMT', 185.00, 'DAY', 'DipBuyer', 'Filled')
        """
    )
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (3102, 0, 3101, 'TG_FILLED_BRACKET', 'A1', 'EXIT', 'QCOM', 'STK', 'SMART', 'SELL', 35, 'LOC', 192.13, 'DAY', 'DipBuyer', 'Submitted')
        """
    )
    await db.commit()

    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()
    mock_notifier.send_loc_execution_anomaly = AsyncMock()

    mock_bar = MagicMock()
    mock_bar.close = 194.23
    mock_bar.date = date(2026, 7, 8)
    mock_ib = MagicMock()
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Act
    with (
        patch.object(manager, "_is_near_or_after_market_close", return_value=True),
        patch.object(manager, "_is_bar_from_today", return_value=True),
        patch("asyncio.sleep", AsyncMock()),
    ):
        try:
            await manager._cancel_order_in_db(3102, 202, "Order Canceled")
            await asyncio.gather(
                *[
                    task
                    for task in asyncio.all_tasks()
                    if task is not asyncio.current_task()
                ]
            )
        finally:
            db.close = original_close

    # Assert: LOC anomaly alarm MUST be dispatched because entry was filled and close >= limit
    mock_notifier.send_loc_execution_anomaly.assert_called_once_with(
        order_id=3102,
        symbol="QCOM",
        action="SELL",
        limit_price=Decimal("192.13"),
        close_price=Decimal("194.23"),
        quantity=Decimal("35"),
    )


@pytest.mark.asyncio
async def test_update_order_status_db_order_not_found(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that updating status for non-existent order returns False."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    try:
        updated = await manager._update_order_status_db(99999, "Submitted", 0)
        assert updated is False
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_has_sibling_exit_legs_standalone_db_and_error(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies _has_sibling_exit_legs handles db=None and db exceptions gracefully."""
    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    try:
        # Call with db=None
        has_siblings = await manager._has_sibling_exit_legs(12345, db=None)
        assert has_siblings is False

        # Simulate DB exception
        broken_db = MagicMock()
        broken_db.execute = MagicMock(side_effect=Exception("Database error"))
        has_siblings_error = await manager._has_sibling_exit_legs(12345, db=broken_db)
        assert has_siblings_error is False
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_cancellation_and_error_suppressed_for_warning_399_and_duplicate(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that cancellation and error alerts are suppressed for warning 399 or duplicate notifications."""
    mock_notifier = MagicMock()
    mock_notifier.send_order_failed = AsyncMock()

    original_close = db.close
    db.close = AsyncMock()

    async def db_factory():
        return db

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    try:
        # 1. Warning 399 pre-market hold suppression for cancelled
        manager._orders_with_warning_399.add(5001)
        await manager._handle_cancelled_status(5001, reason="Order held pre-market")
        mock_notifier.send_order_failed.assert_not_called()

        # 2. Duplicate cancelled notification suppression
        manager._notified_cancelled_order_ids.add(5002)
        await manager._handle_cancelled_status(5002, reason="Normal cancel")
        mock_notifier.send_order_failed.assert_not_called()

        # 3. Warning 399 suppression for error
        await manager._handle_error_status(5001, reason="Held pre-market")
        mock_notifier.send_order_failed.assert_not_called()

        # 4. Duplicate error suppression
        manager._notified_cancelled_order_ids.add(5003)
        await manager._handle_error_status(5003, reason="Error")
        mock_notifier.send_order_failed.assert_not_called()
    finally:
        db.close = original_close


@pytest.mark.asyncio
async def test_on_error_records_pre_market_warning_and_ignores_broadcast_retriable(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies on_error records 399 warning and handles broadcast retriable errors without crashing."""
    mock_notifier = MagicMock()
    mock_retriable_cb = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=mock_retriable_cb,
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # 1. Error with code 399
    manager.on_error(
        request_id=777, error_code=399, error_string="Order held until market open"
    )
    assert 777 in manager._orders_with_warning_399

    # 2. Retriable error with broadcast request_id <= 0
    await manager._process_error(
        request_id=-1,
        error_code=1100,
        error_string="Connectivity lost",
        error_class=ErrorClass.RETRIABLE,
    )
    mock_retriable_cb.assert_not_called()

    # 3. Trigger LOC verification with None order_row
    manager._trigger_loc_verification_if_needed(888, None, "AAPL")


@pytest.mark.asyncio
async def test_loc_verification_with_futures_contract(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that LOC verification correctly identifies FUT sec_type and creates Future contract."""
    from ib_async import Future

    mock_ib = MagicMock()
    mock_notifier = MagicMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(return_value=db),
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Insert a future LOC order into SQLite
    await db.execute(
        """
        INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, status)
        VALUES (9991, 12345, NULL, 'TG_FUT_LOC', 'DU123456', 'ENTRY', 'MNQU6', 'FUT', 'CME', 'BUY', 1, 'LOC', 700.0, 'DAY', 'PreSubmitted')
        """
    )
    await db.commit()

    # 1. Verify _fetch_cancellation_context fetches sec_type and exchange
    (
        order_row,
        has_filled_sibling,
        has_siblings,
    ) = await manager._fetch_cancellation_context(9991, db)
    assert order_row is not None
    assert order_row["sec_type"] == "FUT"
    assert order_row["exchange"] == "CME"
    assert order_row["symbol"] == "MNQU6"

    # 2. Verify _fetch_loc_closing_bar requests historical data using a Future contract
    mock_bar = MagicMock()
    mock_bar.date = "20260708"
    mock_ib.reqHistoricalDataAsync = AsyncMock(return_value=[mock_bar])
    with (
        patch("asyncio.sleep", AsyncMock()),
        patch.object(manager, "_is_bar_from_today", return_value=True),
    ):
        result_bar = await manager._fetch_loc_closing_bar(
            symbol="MNQU6",
            order_id=9991,
            sec_type="FUT",
            exchange="CME",
        )
    assert result_bar is mock_bar
    mock_ib.reqHistoricalDataAsync.assert_called_once()
    called_contract = mock_ib.reqHistoricalDataAsync.call_args.kwargs["contract"]
    assert isinstance(called_contract, Future)
    assert called_contract.localSymbol == "MNQU6"
    assert called_contract.exchange == "CME"
    assert called_contract.currency == "USD"


@pytest.mark.asyncio
async def test_save_execution_rejects_orphan_exit_execution_when_entry_cancelled(
    db: aiosqlite.Connection, mock_config: Config
) -> None:
    """Verifies that _save_execution refuses to insert an execution for an exit order whose entry was cancelled."""
    mock_ib = MagicMock()
    mock_notifier = MagicMock()
    original_close = db.close
    db.close = AsyncMock()

    manager = TwsCallbacksManager(
        db_factory=AsyncMock(return_value=db),
        interactive_brokers=mock_ib,
        notifier=mock_notifier,
        config=mock_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    try:
        # 1. Trade-Gruppe mit storniertem Entry und verwaister Exit-Order
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, status)
            VALUES (8801, 10001, NULL, 'TG_ORPHAN_TEST', 'U12345', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'MKT', 150.0, 'DAY', 'Cancelled')
            """
        )
        await db.execute(
            """
            INSERT INTO orders (order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, tif, status)
            VALUES (8802, 10002, 8801, 'TG_ORPHAN_TEST', 'U12345', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LOC', 155.0, 'DAY', 'Submitted')
            """
        )
        await db.commit()

        # 2. Ausführung für Exit-Order trifft ein
        await manager._save_execution(
            exec_id="EXEC_ORPHAN_REJECT_1",
            order_id=8802,
            price=Decimal("155.0"),
            qty=Decimal("10.0"),
            currency="USD",
            executed_at="2026-10-15 15:59:00",
            symbol="AAPL",
        )

        # 3. Verifikation: Execution darf NICHT in der DB gespeichert worden sein
        async with db.execute(
            "SELECT COUNT(*) as count FROM executions WHERE exec_id = 'EXEC_ORPHAN_REJECT_1'"
        ) as cursor:
            row = await cursor.fetchone()
            assert row["count"] == 0
    finally:
        db.close = original_close
