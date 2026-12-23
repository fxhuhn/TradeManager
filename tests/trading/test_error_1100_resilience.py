"""Unit- und Integrationstests für Error-1100-Resilienz, perm_id=0-Schutz und Doppel-Order-Vermeidung."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import aiosqlite
import pytest
from ib_async import Contract, LimitOrder, Order, OrderStatus, Trade

from app.core.config import Config
from app.core.models import OrderRow
from app.services.alert_watcher import AlertState, check_unconfirmed_submitted_orders
from app.trading.callbacks import TwsCallbacksManager
from app.trading.recovery import (
    _sync_active_order_status,
    run_recovery,
    should_requeue_unconfirmed_order,
)
from app.trading.worker import (
    WorkerExecutionContext,
    _place_and_verify_order,
    execution_worker,
    should_abort_unconfirmed_submission,
)


def _make_mock_notifier() -> MagicMock:
    """Erstellt einen asynchronen Mock-TelegramNotifier."""
    notifier = MagicMock()
    notifier.send_message = AsyncMock(return_value=True)
    notifier.send_order_failed = AsyncMock(return_value=True)
    notifier.send_broker_connection_status = AsyncMock(return_value=True)
    notifier.send_bracket_order_submitted = AsyncMock(return_value=True)
    notifier.send_system_status = AsyncMock(return_value=True)
    return notifier


def _make_sample_order_row(
    order_id: int = 2596,
    perm_id: int | None = None,
    status: str = "Submitted",
    retry_count: int = 0,
    transmitted_at: str | None = None,
) -> OrderRow:
    """Erstellt eine Beispiel-OrderRow für Tests."""
    return OrderRow(
        order_id=order_id,
        perm_id=perm_id,
        parent_id=2542,
        trade_group_id="1908_TurnoverTiming_0.5_AAPL",
        account_id="U19605236",
        bracket_role="EXIT",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=14,
        order_type="MOC",
        target_price=None,
        tif="DAY",
        strategy_name="TurnoverTiming_0.5",
        status=status,
        retry_count=retry_count,
        transmitted_at=transmitted_at,
    )


@pytest.mark.parametrize(
    "tws_status, perm_id, transmit, broker_connected, expected",
    [
        # Doppel-Order-Schutz: reguläre TWS-Latenz > 2s bei aktivem WAN darf NICHT abbrechen
        ("PendingSubmit", 0, True, True, False),
        ("PendingSubmit", None, True, True, False),
        # WAN-Ausfall während placeOrder mit transmit=True -> Abbruch & Reset
        ("PendingSubmit", 0, True, False, True),
        ("PendingSubmit", None, True, False, True),
        # Parent-Leg mit transmit=False wartet regulär auf Child-Legs -> kein Abbruch
        ("PendingSubmit", 0, False, False, False),
        # Bereits bestätigte Order (perm_id > 0 oder Status Submitted) -> kein Abbruch
        ("PendingSubmit", 12345, True, False, False),
        ("Submitted", 0, True, False, False),
        ("PreSubmitted", 0, True, False, False),
    ],
)
def test_should_abort_unconfirmed_submission_matrix(
    tws_status: str,
    perm_id: int | None,
    transmit: bool,
    broker_connected: bool,
    expected: bool,
) -> None:
    """Prüft alle Zustandsübergänge der Pure Function should_abort_unconfirmed_submission."""
    # Act
    result = should_abort_unconfirmed_submission(
        tws_status=tws_status,
        perm_id=perm_id,
        transmit=transmit,
        broker_connected=broker_connected,
    )

    # Assert
    assert result is expected


@pytest.mark.parametrize(
    "order_status, perm_id, seconds_ago, expected",
    [
        # Grace-Period-Grenzen (29s vs 30s)
        ("Submitted", 0, 29, False),
        ("Submitted", None, 29, False),
        ("Submitted", 0, 30, True),
        ("Submitted", None, 45, True),
        # Bereits bestätigte Order (perm_id > 0) oder PreSubmitted -> kein Requeue
        ("Submitted", 99999, 60, False),
        ("PreSubmitted", 0, 60, False),
        ("Created", 0, 60, False),
    ],
)
def test_should_requeue_unconfirmed_order_boundaries(
    order_status: str,
    perm_id: int | None,
    seconds_ago: int,
    expected: bool,
) -> None:
    """Prüft die exakte 30s-Grace-Period und perm_id-Grenzen in should_requeue_unconfirmed_order."""
    # Arrange
    now_utc = datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)
    transmitted_at = (now_utc - timedelta(seconds=seconds_ago)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    # Act
    result = should_requeue_unconfirmed_order(
        order_status=order_status,
        perm_id=perm_id,
        transmitted_at=transmitted_at,
        now_utc=now_utc,
        grace_period_seconds=30,
    )

    # Assert
    assert result is expected


def test_should_requeue_unconfirmed_order_handles_missing_or_invalid_timestamp() -> (
    None
):
    """Prüft Fallback auf True bei fehlendem oder ungültigem transmitted_at."""
    # Arrange
    now_utc = datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)

    # Act & Assert
    assert should_requeue_unconfirmed_order("Submitted", 0, None, now_utc) is True
    assert (
        should_requeue_unconfirmed_order("Submitted", 0, "invalid-ts", now_utc) is True
    )


@pytest.mark.asyncio
async def test_callbacks_on_error_1100_sets_wan_disconnected_synchronously(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Stellt sicher, dass Error 1100 synchron is_broker_connected=False und Event.clear() setzt."""
    # Arrange
    notifier = _make_mock_notifier()
    ib = MagicMock()
    callbacks = TwsCallbacksManager(
        db_factory=AsyncMock(return_value=db),
        interactive_brokers=ib,
        notifier=notifier,
        config=test_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )
    assert callbacks.is_broker_connected is True
    assert callbacks.broker_connected_event.is_set() is True

    # Act: Synchrones Auslösen von Error 1100 (noch vor dem nächsten await!)
    callbacks.on_error(
        -1, 1100, "Connectivity between CapTrader and TWS has been lost."
    )

    # Assert: Sofort synchron sichtbar
    assert callbacks.is_broker_connected is False
    assert callbacks.broker_connected_event.is_set() is False

    # Zweites Error 1100 darf keine doppelte Telegram-Meldung auslösen
    callbacks.on_error(
        -1, 1100, "Connectivity between CapTrader and TWS has been lost."
    )
    await asyncio.sleep(0.05)
    assert notifier.send_broker_connection_status.await_count == 1

    # Act: Synchrones Auslösen von Error 1102
    callbacks.on_error(-1, 1102, "Connectivity restored.")
    assert callbacks.is_broker_connected is True
    assert callbacks.broker_connected_event.is_set() is True
    await asyncio.sleep(0.05)
    assert notifier.send_broker_connection_status.await_count == 2


@pytest.mark.asyncio
async def test_callbacks_update_order_status_does_not_overwrite_valid_perm_id_with_zero(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Stellt sicher, dass ein spätes Status-Update mit perm_id=0 eine gültige perm_id nicht überschreibt."""
    # Arrange
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count
        ) VALUES (
            2600, 987654, NULL, '1908_AAPL', 'U19605236', 'EXIT',
            'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL,
            'DAY', 'TurnoverTiming_0.5', 'Submitted', 0
        )
        """
    )
    await db.commit()

    async def db_factory() -> aiosqlite.Connection:
        connection = await aiosqlite.connect("file::memory:?cache=shared", uri=True)
        connection.row_factory = aiosqlite.Row
        return connection

    callbacks = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=_make_mock_notifier(),
        config=test_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    # Act
    updated = await callbacks._update_order_status_db(
        order_id=2600,
        status="PreSubmitted",
        permanent_id=0,
        event_symbol="AAPL",
    )

    # Assert
    assert updated is True
    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 2600"
    ) as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "PreSubmitted"
    assert row["perm_id"] == 987654


@pytest.mark.asyncio
async def test_execution_worker_waits_for_broker_wan_restore_before_processing(
    test_config: Config,
) -> None:
    """Prüft, dass execution_worker bei aktivem Socket aber fehlendem Broker-WAN wartet."""
    # Arrange
    queue: asyncio.Queue[str] = asyncio.Queue()
    await queue.put("1908_AAPL")

    broker_connected_state = False
    broker_event = asyncio.Event()
    ib = MagicMock()
    ib.isConnected.return_value = True

    processed_groups: list[str] = []

    async def fake_db_factory() -> aiosqlite.Connection:
        mock_db = MagicMock()
        mock_db.close = AsyncMock()
        return mock_db

    async def fake_process_trade_group(
        db: aiosqlite.Connection,
        interactive_brokers: MagicMock,
        trade_group_id: str,
        notifier: MagicMock,
        config: Config,
        is_broker_connected: object = None,
        broker_connected_event: object = None,
    ) -> None:
        processed_groups.append(trade_group_id)

    from unittest.mock import patch

    with patch(
        "app.trading.worker.process_trade_group", side_effect=fake_process_trade_group
    ):
        worker_task = asyncio.create_task(
            execution_worker(
                db_factory=fake_db_factory,
                interactive_brokers=ib,
                queue=queue,
                notifier=_make_mock_notifier(),
                config=test_config,
                is_broker_connected=lambda: broker_connected_state,
                broker_connected_event=broker_event,
            )
        )

        # Act 1: Während WAN down ist, darf nichts verarbeitet werden
        await asyncio.sleep(0.05)
        assert processed_groups == []

        # Act 2: WAN wiederherstellen -> sofortige Verarbeitung
        broker_connected_state = True
        broker_event.set()
        await asyncio.wait_for(queue.join(), timeout=2.0)

        worker_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker_task

    # Assert
    assert processed_groups == ["1908_AAPL"]


@pytest.mark.asyncio
async def test_place_and_verify_order_resets_to_created_on_wan_drop_during_submission(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Bei WAN-Verlust und PendingSubmit/permId=0 wird Order auf Created zurückgesetzt (kein Erfolg)."""
    # Arrange
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES (
            2596, NULL, NULL, '1908_AAPL', 'U19605236', 'EXIT',
            'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL,
            'DAY', 'TurnoverTiming_0.5', 'Submitted', 0, '2026-12-04 05:16:06'
        )
        """
    )
    await db.commit()

    ib_order = Order(action="SELL", totalQuantity=14, orderType="MOC", transmit=True)
    ib_order.orderId = 2596
    ib_order.permId = 0
    trade = Trade(
        contract=Contract(
            symbol="AAPL", secType="STK", exchange="SMART", currency="USD"
        ),
        order=ib_order,
        orderStatus=OrderStatus(orderId=2596, status="PendingSubmit"),
    )
    ib = MagicMock()
    ib.placeOrder.return_value = trade
    notifier = _make_mock_notifier()
    order_row = _make_sample_order_row(order_id=2596, status="Submitted", retry_count=0)

    # Act
    from unittest.mock import patch

    with patch("app.trading.worker._wait_for_order_submission", new=AsyncMock()):
        success = await _place_and_verify_order(
            context=WorkerExecutionContext(
                database=db,
                interactive_brokers=ib,
                notifier=notifier,
                config=test_config,
            ),
            contract=trade.contract,
            ib_order=ib_order,
            order_row=order_row,
            tws_order_id=2596,
            is_broker_connected=lambda: False,
        )

    # Assert
    assert success is False
    async with db.execute(
        "SELECT status, perm_id, transmitted_at, retry_count FROM orders WHERE order_id = 2596"
    ) as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "Created"
    assert row["perm_id"] is None
    assert row["transmitted_at"] is None
    assert row["retry_count"] == 1
    notifier.send_order_failed.assert_not_awaited()


@pytest.mark.asyncio
async def test_place_and_verify_order_allows_slow_ack_when_wan_connected(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Doppel-Order-Schutz: Bei aktivem WAN führt PendingSubmit nach 2s NICHT zum Reset."""
    # Arrange
    ib_order = Order(action="SELL", totalQuantity=14, orderType="MOC", transmit=True)
    ib_order.orderId = 2600
    ib_order.permId = 0
    trade = Trade(
        contract=Contract(
            symbol="AAPL", secType="STK", exchange="SMART", currency="USD"
        ),
        order=ib_order,
        orderStatus=OrderStatus(orderId=2600, status="PendingSubmit"),
    )
    ib = MagicMock()
    ib.placeOrder.return_value = trade
    order_row = _make_sample_order_row(order_id=2600, status="Submitted", retry_count=0)

    # Act
    from unittest.mock import patch

    with patch("app.trading.worker._wait_for_order_submission", new=AsyncMock()):
        success = await _place_and_verify_order(
            context=WorkerExecutionContext(
                database=db,
                interactive_brokers=ib,
                notifier=_make_mock_notifier(),
                config=test_config,
            ),
            contract=trade.contract,
            ib_order=ib_order,
            order_row=order_row,
            tws_order_id=2600,
            is_broker_connected=lambda: True,
        )

    # Assert
    assert success is True


@pytest.mark.asyncio
async def test_recovery_requeues_unconfirmed_order_ignoring_stale_open_trades_cache(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Recovery nutzt echte reqOpenOrdersAsync()-Antwort und re-queued perm_id=0-Orders nach 30s."""
    # Arrange: 2 Orders (eine 45s alt -> Requeue, eine 5s alt -> Grace Period, unverändert)
    now_utc = datetime.now(UTC)
    old_ts = (now_utc - timedelta(seconds=45)).strftime("%Y-%m-%d %H:%M:%S")
    fresh_ts = (now_utc - timedelta(seconds=5)).strftime("%Y-%m-%d %H:%M:%S")

    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES
        (2596, 0, NULL, '1908_AAPL', 'U19605236', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL, 'DAY', 'TurnoverTiming_0.5', 'Submitted', 0, ?),
        (2597, 0, NULL, '1938_FISV', 'U19605236', 'EXIT', 'FISV', 'STK', 'SMART', 'SELL', 90, 'LOC', '56.07', 'DAY', 'DipBuyer', 'Submitted', 0, ?)
        """,
        (old_ts, fresh_ts),
    )
    await db.commit()

    # Stale openTrades()-Cache enthält fälschlicherweise 2596 & 2597, aber reqOpenOrdersAsync() liefert []
    stale_order = LimitOrder("SELL", 90, 56.07)
    stale_order.orderId = 2596
    stale_order.permId = 0
    stale_trade = Trade(
        contract=Contract(
            symbol="AAPL", secType="STK", exchange="SMART", currency="USD"
        ),
        order=stale_order,
        orderStatus=OrderStatus(orderId=2596, status="PendingSubmit"),
    )

    ib = MagicMock()
    ib.isConnected.return_value = True
    ib.reqOpenOrdersAsync = AsyncMock(return_value=[])
    ib.reqCompletedOrdersAsync = AsyncMock(return_value=[])
    ib.openTrades.return_value = [stale_trade]
    ib.trades.return_value = [stale_trade]
    ib.positions.return_value = []

    queue: asyncio.Queue[str] = asyncio.Queue()
    notifier = _make_mock_notifier()

    # Act
    await run_recovery(
        database_connection=db,
        interactive_brokers_session=ib,
        queue=queue,
        notifier=notifier,
        trigger_settlement_callback=AsyncMock(),
        config=test_config,
        is_broker_connected=lambda: True,
    )

    # Assert
    assert queue.qsize() == 1
    assert await queue.get() == "1908_AAPL"

    async with db.execute(
        "SELECT order_id, status, perm_id, retry_count FROM orders ORDER BY order_id"
    ) as cursor:
        rows = await cursor.fetchall()

    # 2596 (> 30s) wurde auf Created zurückgesetzt
    assert rows[0]["order_id"] == 2596
    assert rows[0]["status"] == "Created"
    assert rows[0]["perm_id"] is None
    assert rows[0]["retry_count"] == 1

    # 2597 (< 30s Grace-Period) blieb unverändert Submitted
    assert rows[1]["order_id"] == 2597
    assert rows[1]["status"] == "Submitted"


@pytest.mark.asyncio
async def test_recovery_skips_when_broker_wan_disconnected_or_open_orders_timeout(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Recovery bricht ab, wenn WAN getrennt ist oder reqOpenOrdersAsync() in Timeout läuft."""
    # Arrange
    ib = MagicMock()
    ib.isConnected.return_value = True
    ib.reqOpenOrdersAsync = AsyncMock(side_effect=TimeoutError())
    queue: asyncio.Queue[str] = asyncio.Queue()

    # Act 1: WAN disconnected -> reqOpenOrdersAsync wird gar nicht erst aufgerufen
    await run_recovery(
        database_connection=db,
        interactive_brokers_session=ib,
        queue=queue,
        notifier=_make_mock_notifier(),
        trigger_settlement_callback=AsyncMock(),
        config=test_config,
        is_broker_connected=lambda: False,
    )
    ib.reqOpenOrdersAsync.assert_not_awaited()

    # Act 2: WAN connected, aber TimeoutError -> sauberer Abbruch ohne Exception
    await run_recovery(
        database_connection=db,
        interactive_brokers_session=ib,
        queue=queue,
        notifier=_make_mock_notifier(),
        trigger_settlement_callback=AsyncMock(),
        config=test_config,
        is_broker_connected=lambda: True,
    )
    ib.reqOpenOrdersAsync.assert_awaited_once()
    assert queue.empty()


@pytest.mark.asyncio
async def test_sync_active_order_status_preserves_existing_perm_id_on_zero(
    db: aiosqlite.Connection,
) -> None:
    """Recovery Scenario 1 überschreibt niemals eine bestehende perm_id mit 0."""
    # Arrange
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count
        ) VALUES (
            2601, 555123, NULL, '1938_FISV', 'U19605236', 'EXIT',
            'FISV', 'STK', 'SMART', 'SELL', 90, 'LOC', '56.07',
            'DAY', 'DipBuyer', 'Submitted', 0
        )
        """
    )
    await db.commit()

    order = _make_sample_order_row(order_id=2601, perm_id=555123, status="Submitted")
    tws_order = LimitOrder("SELL", 90, 56.07)
    tws_order.orderId = 2601
    tws_order.permId = 0
    tws_trade = Trade(
        contract=Contract(
            symbol="FISV", secType="STK", exchange="SMART", currency="USD"
        ),
        order=tws_order,
        orderStatus=OrderStatus(orderId=2601, status="PreSubmitted"),
    )

    # Act
    await _sync_active_order_status(db, order, tws_trade)

    # Assert
    async with db.execute(
        "SELECT status, perm_id FROM orders WHERE order_id = 2601"
    ) as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "PreSubmitted"
    assert row["perm_id"] == 555123


@pytest.mark.asyncio
async def test_check_unconfirmed_submitted_orders_alerts_outside_us_hours_and_deduplicates(
    db: aiosqlite.Connection,
) -> None:
    """24/7-Watchdog alarmiert Mo-Fr auch um 06:21 CET (05:21 UTC) und dedupliziert sauber."""
    # Arrange: Freitag 05:21 UTC (06:21 CET), Order um 05:16 UTC gesendet (5 Min alt)
    now_utc = datetime(2026, 12, 4, 5, 21, 0, tzinfo=UTC)
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES
        (2596, 0, NULL, '1908_AAPL', 'U19605236', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL, 'DAY', 'TurnoverTiming_0.5', 'Submitted', 0, '2026-12-04 05:16:00'),
        (2599, 0, NULL, '1938_FISV', 'U19605236', 'EXIT', 'FISV', 'STK', 'SMART', 'SELL', 90, 'LOC', '56.07', 'DAY', 'DipBuyer', 'Submitted', 0, '2026-12-04 05:18:00')
        """
    )
    await db.commit()

    notifier = _make_mock_notifier()
    state = AlertState()

    # Act 1: Erster Lauf -> 2596 (5 Min alt) wird gemeldet, 2599 (3 Min alt) nicht
    await check_unconfirmed_submitted_orders(
        db=db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=now_utc,
    )
    assert notifier.send_message.await_count == 1
    assert state.is_unconfirmed_order_reported(2596) is True
    assert state.is_unconfirmed_order_reported(2599) is False

    # Act 2: Zweiter Lauf -> Deduplizierung verhindert erneuten Alarm für 2596
    await check_unconfirmed_submitted_orders(
        db=db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=now_utc,
    )
    assert notifier.send_message.await_count == 1

    # Act 3: Wochenende (Samstag) -> komplett übersprungen
    saturday_utc = datetime(2026, 12, 5, 10, 0, 0, tzinfo=UTC)
    await check_unconfirmed_submitted_orders(
        db=db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=saturday_utc,
    )
    assert notifier.send_message.await_count == 1

    # Act 4: Sobald perm_id > 0 bestätigt ist, wird AlertState bereinigt
    await db.execute("UPDATE orders SET perm_id = 777888 WHERE order_id = 2596")
    await db.commit()
    await check_unconfirmed_submitted_orders(
        db=db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=now_utc,
    )
    assert state.is_unconfirmed_order_reported(2596) is False


@pytest.mark.asyncio
async def test_handle_unconfirmed_submission_marks_error_when_max_retries_exceeded(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Überschreitet retry_count max_retries bei WAN-Abbruch, wird Order auf Error gesetzt und alarmiert."""
    # Arrange
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES (
            2610, NULL, NULL, '1908_AAPL', 'U19605236', 'EXIT',
            'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL,
            'DAY', 'TurnoverTiming_0.5', 'Submitted', 3, '2026-12-04 05:16:06'
        )
        """
    )
    await db.commit()

    ib_order = Order(action="SELL", totalQuantity=14, orderType="MOC", transmit=True)
    ib_order.orderId = 2610
    ib_order.permId = 0
    trade = Trade(
        contract=Contract(
            symbol="AAPL", secType="STK", exchange="SMART", currency="USD"
        ),
        order=ib_order,
        orderStatus=OrderStatus(orderId=2610, status="PendingSubmit"),
    )
    ib = MagicMock()
    ib.placeOrder.return_value = trade
    notifier = _make_mock_notifier()
    order_row = _make_sample_order_row(order_id=2610, status="Submitted", retry_count=3)

    # Act
    from unittest.mock import patch

    with patch("app.trading.worker._wait_for_order_submission", new=AsyncMock()):
        success = await _place_and_verify_order(
            context=WorkerExecutionContext(
                database=db,
                interactive_brokers=ib,
                notifier=notifier,
                config=test_config,
            ),
            contract=trade.contract,
            ib_order=ib_order,
            order_row=order_row,
            tws_order_id=2610,
            is_broker_connected=lambda: False,
        )

    # Assert
    assert success is False
    async with db.execute("SELECT status FROM orders WHERE order_id = 2610") as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "Error"
    notifier.send_order_failed.assert_awaited_once()


@pytest.mark.asyncio
async def test_ensure_entry_order_submitted_preserves_children_when_entry_deferred_to_created(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Wird ENTRY wegen WAN-Verlust auf Created zurückgesetzt, bleiben Child-Orders unberührt Created."""
    # Arrange
    from unittest.mock import patch

    from app.trading.worker import _ensure_entry_order_submitted

    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count
        ) VALUES
        (-1, NULL, NULL, 'TG_DEFER', 'U19605236', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', '200.0', 'DAY', 'S1', 'Created', 0),
        (-2, NULL, -1, 'TG_DEFER', 'U19605236', 'SL', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'STP', '190.0', 'GTC', 'S1', 'Created', 0)
        """
    )
    await db.commit()

    entry_row = _make_sample_order_row(order_id=-1, status="Created")
    child_row = _make_sample_order_row(order_id=-2, status="Created")
    deferred_entry = _make_sample_order_row(order_id=2615, status="Created")

    # Act
    with patch(
        "app.trading.worker._process_entry_order",
        new=AsyncMock(return_value=deferred_entry),
    ):
        result = await _ensure_entry_order_submitted(
            context=WorkerExecutionContext(
                database=db,
                interactive_brokers=MagicMock(),
                notifier=_make_mock_notifier(),
                config=test_config,
            ),
            entry_order=entry_row,
            child_orders=[child_row],
            trade_group_id="TG_DEFER",
            placed_orders=[],
            is_broker_connected=lambda: False,
        )

    # Assert
    assert result is None
    async with db.execute("SELECT status FROM orders WHERE order_id = -2") as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "Created"


@pytest.mark.asyncio
async def test_wait_for_broker_connection_fallback_sleep_without_event() -> None:
    """Prüft Fallback auf asyncio.sleep(5.0), wenn kein broker_connected_event übergeben wurde."""
    # Arrange
    from unittest.mock import patch

    from app.trading.worker import _wait_for_broker_connection

    ib = MagicMock()
    ib.isConnected.return_value = True
    wan_states = [False, True]

    # Act
    with patch("asyncio.sleep", new=AsyncMock()) as mock_sleep:
        await _wait_for_broker_connection(
            interactive_brokers=ib,
            trade_group_id="TG_SLEEP",
            is_broker_connected=lambda: wan_states.pop(0),
            broker_connected_event=None,
        )

    # Assert
    mock_sleep.assert_awaited_once_with(5.0)


@pytest.mark.asyncio
async def test_recovery_marks_unconfirmed_order_error_when_max_retries_exceeded(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Recovery setzt unbestätigte Order (perm_id=0) auf Error, wenn max_retries erreicht ist."""
    # Arrange
    old_ts = (datetime.now(UTC) - timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S")
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES (
            2620, 0, NULL, '1908_AAPL', 'U19605236', 'EXIT',
            'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL,
            'DAY', 'TurnoverTiming_0.5', 'Submitted', 3, ?
        )
        """,
        (old_ts,),
    )
    await db.commit()

    ib = MagicMock()
    ib.isConnected.return_value = True
    ib.reqOpenOrdersAsync = AsyncMock(return_value=[])
    ib.reqCompletedOrdersAsync = AsyncMock(return_value=[])
    ib.openTrades.return_value = []
    ib.trades.return_value = []
    ib.positions.return_value = []

    queue: asyncio.Queue[str] = asyncio.Queue()
    notifier = _make_mock_notifier()

    # Act
    await run_recovery(
        database_connection=db,
        interactive_brokers_session=ib,
        queue=queue,
        notifier=notifier,
        trigger_settlement_callback=AsyncMock(),
        config=test_config,
        is_broker_connected=lambda: True,
    )

    # Assert
    assert queue.empty()
    async with db.execute("SELECT status FROM orders WHERE order_id = 2620") as cursor:
        row = await cursor.fetchone()
    assert row is not None
    assert row["status"] == "Error"
    notifier.send_order_failed.assert_awaited_once()


@pytest.mark.asyncio
async def test_check_unconfirmed_submitted_orders_handles_invalid_timestamp_and_db_error(
    db: aiosqlite.Connection,
) -> None:
    """Prüft Fehlertoleranz bei ungültigem transmitted_at und DB-Exceptions."""
    # Arrange
    now_utc = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price,
            tif, strategy_name, status, retry_count, transmitted_at
        ) VALUES (
            2625, 0, NULL, '1908_AAPL', 'U19605236', 'EXIT',
            'AAPL', 'STK', 'SMART', 'SELL', 14, 'MOC', NULL,
            'DAY', 'TurnoverTiming_0.5', 'Submitted', 0, 'not-a-timestamp'
        )
        """
    )
    await db.commit()

    notifier = _make_mock_notifier()
    state = AlertState()

    # Act 1: Ungültiger Timestamp wird übersprungen
    await check_unconfirmed_submitted_orders(
        db=db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=now_utc,
    )
    notifier.send_message.assert_not_awaited()

    # Act 2: DB-Fehler wird sauber abgefangen
    broken_db = MagicMock()
    broken_db.execute.side_effect = RuntimeError("DB failure")
    await check_unconfirmed_submitted_orders(
        db=broken_db,
        notifier=notifier,
        state=state,
        threshold_minutes=5,
        current_time=now_utc,
    )
    notifier.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_orchestrator_wan_check_and_flex_sync_callback(
    test_config: Config,
) -> None:
    """Prüft _is_broker_connected, run_recovery_callback WAN-Skip und run_flex_sync_callback."""
    # Arrange
    from dataclasses import replace
    from decimal import Decimal
    from pathlib import Path
    from unittest.mock import patch

    from app.core.config import FlexQueryConfig
    from app.main import TradingSystemOrchestrator
    from app.services.flex_query.service import ReconciliationReport

    ib = MagicMock()
    ib.isConnected.return_value = True
    orchestrator = TradingSystemOrchestrator(
        config=test_config,
        root_directory_path=Path("."),
        database_path=Path(":memory:"),
        interactive_brokers=ib,
        notifier=_make_mock_notifier(),
        queue=asyncio.Queue(),
        container_manager=MagicMock(),
        telegram_bot=MagicMock(),
    )

    # Ohne callbacks_manager -> Fallback auf ib.isConnected()
    assert orchestrator._is_broker_connected() is True

    # Mit callbacks_manager im WAN-Ausfall -> Recovery übersprungen
    mock_cb = MagicMock()
    mock_cb.is_broker_connected = False
    orchestrator.callbacks_manager = mock_cb
    assert orchestrator._is_broker_connected() is False
    with patch("app.main.run_recovery", new=AsyncMock()) as mock_recovery:
        await orchestrator.run_recovery_callback()
        mock_recovery.assert_not_awaited()

    # Flex-Sync ohne Token -> Fehlermeldung
    no_token_msg = await orchestrator.run_flex_sync_callback()
    assert "nicht hinterlegt" in no_token_msg

    # Flex-Sync mit Token & Query-ID -> formatierter Bericht
    orchestrator.config = replace(
        test_config,
        flex_query=FlexQueryConfig(token="tok123", query_id="999"),
    )
    fake_db = MagicMock()
    fake_db.close = AsyncMock()
    orchestrator.create_database_connection = AsyncMock(return_value=fake_db)  # type: ignore[method-assign]

    report = ReconciliationReport(
        account_id="U19605236",
        from_date="2026-12-04",
        to_date="2026-12-04",
        total_parsed=3,
        inserted_count=2,
        skipped_duplicate_count=1,
        allocated_to_trades_count=1,
        account_level_count=1,
        total_trade_adjustments_base=Decimal("-1.50"),
        total_account_expenses_base=Decimal("-2.00"),
        reconciled_trades_count=1,
        settled_trades_count=1,
    )
    with patch(
        "app.services.flex_query.service.FlexReconciliationService.sync_and_reconcile",
        new=AsyncMock(return_value=report),
    ):
        ok_msg = await orchestrator.run_flex_sync_callback()

    # Assert
    assert "Flex-Sync erfolgreich" in ok_msg
    assert "1 Fills abgeglichen" in ok_msg
    fake_db.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_telegram_command_listener_polling_loop_backoff_and_cancel(
    test_config: Config,
) -> None:
    """Prüft start_polling inkl. Update-Dispatch, Token-Redaction bei Fehler und CancelledError."""
    # Arrange
    from dataclasses import replace
    from unittest.mock import patch

    from app.core.config import TelegramConfig
    from app.services.telegram_bot import TelegramCommandListener

    active_config = replace(
        test_config,
        telegram=TelegramConfig(
            bot_token="123456:REAL_TOKEN_XYZ",
            chat_id="999999",
            enable_commands=True,
            rate_limit_delay_s=0.0,
            request_timeout_s=5.0,
            docker_socket_path="/nonexistent/docker.sock",
        ),
    )
    listener = TelegramCommandListener(
        config=active_config,
        notifier=_make_mock_notifier(),
        container_manager=MagicMock(),
        trigger_reconnect_callback=AsyncMock(),
        status_provider_callback=AsyncMock(return_value="OK"),
    )

    call_count = 0

    async def fake_fetch_updates() -> list[dict[str, object]]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [{"update_id": 1}]
        if call_count == 2:
            raise RuntimeError("HTTP error with 123456:REAL_TOKEN_XYZ")
        raise asyncio.CancelledError()

    # Act
    with (
        patch.object(
            listener, "_register_bot_commands", new=AsyncMock(return_value=True)
        ),
        patch.object(listener, "_fetch_updates", side_effect=fake_fetch_updates),
        patch.object(
            listener, "_process_single_update", new=AsyncMock()
        ) as mock_process,
        patch("asyncio.sleep", new=AsyncMock()) as mock_sleep,
    ):
        await listener.start_polling()

    # Assert
    mock_process.assert_awaited_once_with({"update_id": 1})
    mock_sleep.assert_awaited_once_with(2.0)
    assert listener._is_running is False


def _make_inactive_trade() -> MagicMock:
    """Erstellt einen Mock-Trade im Status 'Inactive' ohne Log-Einträge."""
    trade = MagicMock()
    trade.orderStatus.status = "Inactive"
    trade.orderStatus.whyHeld = None
    trade.log = []
    return trade


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pre_market_side_effect, benign_result, expected_none",
    [
        # Pre-Market-Hold sofort im ersten Poll erkannt
        ([True], False, True),
        # Pre-Market-Hold erst nach Ablauf der Poll-Schleife erkannt
        ([False] * 10 + [True], False, True),
        # Nur harmlose 399/2109-Warnungen ohne echten Fehler
        ([False] * 11, True, True),
        # Kein Fehler im Log -> Fallback-Fehlermeldung aus Order-Status
        ([False] * 11, False, False),
    ],
)
async def test_poll_for_rejection_error_branches(
    pre_market_side_effect: list[bool],
    benign_result: bool,
    expected_none: bool,
) -> None:
    """Prüft alle Ausstiegspfade von _poll_for_rejection_error."""
    # Arrange
    from unittest.mock import patch

    from app.trading.worker import _poll_for_rejection_error

    trade = _make_inactive_trade()
    order_row = _make_sample_order_row(order_id=2700)

    # Act
    with (
        patch(
            "app.trading.worker.is_trade_pre_market_held",
            side_effect=pre_market_side_effect,
        ),
        patch(
            "app.trading.worker._is_only_benign_trade_warnings",
            return_value=benign_result,
        ),
        patch("asyncio.sleep", new=AsyncMock()),
    ):
        result = await _poll_for_rejection_error(trade, order_row, 2700)

    # Assert
    if expected_none:
        assert result is None
    else:
        assert result == ("Order im Status 'Inactive' abgelehnt oder inaktiviert.", 0)
