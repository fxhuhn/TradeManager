"""Integration tests verifying Early Close & Holiday handling across order_builder, error_codes, worker, callbacks, and alert_watcher."""

from datetime import date, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import aiosqlite
import pytest
from ib_async import Order

from app.core.market_hours import (
    CME_TIMEZONE,
    NEW_YORK_TIMEZONE,
    MarketSessionSchedule,
)
from app.core.models import OrderRow
from app.services.alert_watcher import AlertState, check_dead_orders
from app.trading.callbacks import TwsCallbacksManager
from app.trading.error_codes import is_market_closed_for_symbol
from app.trading.order_builder import (
    build_order,
    compute_loc_gtd_cutoff,
    is_past_loc_gtd_cutoff,
)
from app.trading.worker import WorkerExecutionContext, _apply_loc_gtd_guard


def _make_us_early_close_schedule() -> MarketSessionSchedule:
    return MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )


def _make_cme_early_close_schedule() -> MarketSessionSchedule:
    return MarketSessionSchedule(
        market="CME_EQUITY_INDEX",
        trade_date=date(2026, 12, 24),
        timezone_name="America/Chicago",
        rth_open=datetime(2026, 12, 24, 8, 30, tzinfo=CME_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 12, 0, tzinfo=CME_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )


def _make_closed_schedule() -> MarketSessionSchedule:
    return MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 25),
        timezone_name="America/New_York",
        rth_open=None,
        rth_close=None,
        is_early_close=False,
        is_closed=True,
        source="IBKR_CONTRACT_DETAILS",
    )


def test_future_moc_uses_early_close_activation_time() -> None:
    """Future MOC on Dec 24 sets goodAfterTime to 11:59:00 US/Central (no TimeCondition)."""
    order_row = OrderRow(
        order_id=101,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_FUT_MOC",
        account_id="U123456",
        bracket_role="EXIT",
        symbol="MESZ6",
        sec_type="FUT",
        exchange="CME",
        action="SELL",
        quantity=1,
        order_type="MOC",
        target_price=None,
        tif="DAY",
        strategy_name="TestStrat",
        status="Created",
    )
    now_ct = datetime(2026, 12, 24, 9, 0, tzinfo=CME_TIMEZONE)
    ib_order = build_order(
        order_row, now=now_ct, session_schedule=_make_cme_early_close_schedule()
    )

    assert ib_order.orderType == "MKT"
    assert ib_order.goodAfterTime == "20261224 11:59:00 US/Central"
    assert ib_order.conditions == []


def test_stock_loc_gtd_cutoff_and_market_closed_respect_early_close_and_holiday() -> (
    None
):
    """US Stock LMT+LOC GTD cutoff shifts to 12:48:00 US/Eastern on Dec 24; CLOSED returns True."""
    early_schedule = _make_us_early_close_schedule()
    closed_schedule = _make_closed_schedule()

    before_cutoff = datetime(2026, 12, 24, 12, 47, tzinfo=NEW_YORK_TIMEZONE)
    at_cutoff = datetime(2026, 12, 24, 12, 48, tzinfo=NEW_YORK_TIMEZONE)
    at_close = datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE)

    assert (
        compute_loc_gtd_cutoff("AAPL", before_cutoff, session_schedule=early_schedule)
        == "20261224 12:48:00 US/Eastern"
    )
    assert (
        is_past_loc_gtd_cutoff("AAPL", before_cutoff, session_schedule=early_schedule)
        is False
    )
    assert (
        is_past_loc_gtd_cutoff("AAPL", at_cutoff, session_schedule=early_schedule)
        is True
    )
    assert (
        is_past_loc_gtd_cutoff("AAPL", before_cutoff, session_schedule=closed_schedule)
        is True
    )

    assert (
        is_market_closed_for_symbol(
            "AAPL", before_cutoff, session_schedule=early_schedule
        )
        is False
    )
    assert (
        is_market_closed_for_symbol("AAPL", at_close, session_schedule=early_schedule)
        is True
    )
    assert (
        is_market_closed_for_symbol(
            "AAPL", before_cutoff, session_schedule=closed_schedule
        )
        is True
    )


def test_callbacks_near_market_close_uses_cached_early_close_schedule() -> None:
    """Callbacks suppress EOD cancellations and enable LOC anomaly check from 12:45 ET on Dec 24."""
    mock_schedule_service = MagicMock()
    mock_schedule_service.get_cached_schedule.return_value = (
        _make_us_early_close_schedule()
    )
    manager = TwsCallbacksManager(
        db_factory=AsyncMock(),
        interactive_brokers=MagicMock(),
        notifier=MagicMock(),
        config=MagicMock(),
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
        market_schedule_service=mock_schedule_service,
    )

    assert (
        manager._is_near_or_after_market_close(
            "AAPL", datetime(2026, 12, 24, 12, 44, tzinfo=NEW_YORK_TIMEZONE)
        )
        is False
    )
    assert (
        manager._is_near_or_after_market_close(
            "AAPL", datetime(2026, 12, 24, 12, 45, tzinfo=NEW_YORK_TIMEZONE)
        )
        is True
    )


@pytest.mark.asyncio
async def test_worker_apply_loc_gtd_guard_uses_dynamic_early_close_cutoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifies _apply_loc_gtd_guard sets 12:48:00 US/Eastern on Dec 24 deterministically."""
    fixed_time = datetime(2026, 12, 24, 11, 0, tzinfo=NEW_YORK_TIMEZONE)
    monkeypatch.setattr(
        "app.trading.order_builder.localize_market_time",
        lambda _symbol, _current=None: fixed_time,
    )
    db = await aiosqlite.connect(":memory:")
    db.row_factory = aiosqlite.Row
    await db.execute(
        "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, tif TEXT, status TEXT)"
    )
    await db.execute(
        "INSERT INTO orders (order_id, tif, status) VALUES (201, 'GTC', 'Submitted')"
    )
    await db.commit()

    mock_schedule_service = MagicMock()
    mock_schedule_service.get_effective_schedule_for_order = AsyncMock(
        return_value=_make_us_early_close_schedule()
    )
    mock_notifier = MagicMock()
    mock_notifier.send_message = AsyncMock(return_value=True)

    context = WorkerExecutionContext(
        database=db,
        interactive_brokers=MagicMock(),
        notifier=mock_notifier,
        config=MagicMock(),
        market_schedule_service=mock_schedule_service,
    )
    lmt_child = OrderRow(
        order_id=201,
        perm_id=None,
        parent_id=200,
        trade_group_id="TG_STK_LOC",
        account_id="U123456",
        bracket_role="EXIT",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="LMT",
        target_price=Decimal("250.00"),
        tif="GTC",
        strategy_name="TestStrat",
        status="Submitted",
    )
    loc_sibling = OrderRow(
        order_id=202,
        perm_id=None,
        parent_id=200,
        trade_group_id="TG_STK_LOC",
        account_id="U123456",
        bracket_role="EXIT",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="LOC",
        target_price=Decimal("240.00"),
        tif="DAY",
        strategy_name="TestStrat",
        status="Created",
    )
    ib_order = Order()

    try:
        # Patch current_time in localize_market_time? Better: check directly via monkeypatch or test pre-cutoff
        # Current local time in test environment is before 12:48 ET on 2026-12-24 (05:30 ET)
        can_proceed, updated = await _apply_loc_gtd_guard(
            context=context,
            child=lmt_child,
            sibling_orders=[lmt_child, loc_sibling],
            tws_order_id=201,
            ib_child_order=ib_order,
        )
        assert can_proceed is True
        assert updated.tif == "GTD"
        assert ib_order.goodTillDate == "20261224 12:48:00 US/Eastern"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_alert_watcher_dead_orders_respects_early_close_and_closed_holiday() -> (
    None
):
    """Dead-order watchdog alerts on stuck MOC at 13:20 ET on Dec 24, and skips on Dec 25 CLOSED."""
    db = await aiosqlite.connect(":memory:")
    db.row_factory = aiosqlite.Row
    await db.execute(
        """
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            trade_group_id TEXT,
            symbol TEXT,
            order_type TEXT,
            status TEXT,
            transmitted_at TEXT
        )
        """
    )
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, symbol, order_type, status, transmitted_at)
        VALUES (301, 'TG_MOC_1', 'AAPL', 'MOC', 'Submitted', '2026-12-24 15:00:00')
        """
    )
    await db.commit()

    notifier = MagicMock()
    notifier.send_message = AsyncMock(return_value=True)
    state = AlertState()

    try:
        # On CLOSED holiday, no alert is sent
        await check_dead_orders(
            db=db,
            notifier=notifier,
            state=state,
            threshold_minutes=15,
            current_time=datetime(2026, 12, 25, 13, 20, tzinfo=NEW_YORK_TIMEZONE),
            session_schedule=_make_closed_schedule(),
        )
        notifier.send_message.assert_not_awaited()

        # On Dec 24 Early Close (13:00 ET), at 13:20 ET (> 15 min after close) -> alert fires!
        await check_dead_orders(
            db=db,
            notifier=notifier,
            state=state,
            threshold_minutes=15,
            current_time=datetime(2026, 12, 24, 13, 20, tzinfo=NEW_YORK_TIMEZONE),
            session_schedule=_make_us_early_close_schedule(),
        )
        assert notifier.send_message.await_count == 1
    finally:
        await db.close()
