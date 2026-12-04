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
            db=db,
            interactive_brokers=ib,
            contract=trade.contract,
            ib_order=ib_order,
            order_row=order_row,
            tws_order_id=2596,
            notifier=notifier,
            config=test_config,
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
            db=db,
            interactive_brokers=ib,
            contract=trade.contract,
            ib_order=ib_order,
            order_row=order_row,
            tws_order_id=2600,
            notifier=_make_mock_notifier(),
            config=test_config,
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
