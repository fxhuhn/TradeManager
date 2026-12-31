"""Unit tests for app.services.market_schedule.MarketScheduleService."""

from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.core.market_hours import CME_TIMEZONE, NEW_YORK_TIMEZONE
from app.services.market_schedule import MarketScheduleService


def _make_contract_details(
    liquid_hours: str,
    time_zone_id: str,
    expiry: str = "",
) -> SimpleNamespace:
    return SimpleNamespace(
        contract=SimpleNamespace(lastTradeDateOrContractMonth=expiry),
        liquidHours=liquid_hours,
        timeZoneId=time_zone_id,
    )


@pytest.mark.asyncio
async def test_market_schedule_service_caches_per_market_and_date() -> None:
    """Verifies IBKR is queried only once per (market, date) and Telegram is notified once on Early Close."""
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = True
    mock_ib.reqContractDetailsAsync = AsyncMock(
        return_value=[
            _make_contract_details(
                "20261224:0930-20261224:1300;20261225:CLOSED",
                "US/Eastern",
            )
        ]
    )
    mock_notifier = MagicMock()
    mock_notifier.is_active = True
    mock_notifier.send_message = AsyncMock(return_value=True)

    service = MarketScheduleService(mock_ib, notifier=mock_notifier)
    target = date(2026, 12, 24)

    first = await service.get_schedule("US_EQUITY", target_date=target)
    second = await service.get_schedule("US_EQUITY", target_date=target)

    assert first == second
    assert first.is_early_close is True
    assert first.rth_close == datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE)
    assert mock_ib.reqContractDetailsAsync.await_count == 1
    assert mock_notifier.send_message.await_count == 1

    # Sync cache lookup returns exact same schedule without I/O
    cached = service.get_cached_schedule("AAPL", "STK", target_date=target)
    assert cached == first


@pytest.mark.asyncio
async def test_market_schedule_service_selects_active_cme_contract_and_combines_future_close() -> (
    None
):
    """Verifies CME contract filtering (dte >= 1) and min(SPY 12:00 CT, MES 12:15 CT) = 12:00 CT."""
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = True

    async def fake_req_details(contract: object) -> list[SimpleNamespace]:
        symbol = getattr(contract, "symbol", "")
        if symbol == "SPY":
            return [_make_contract_details("20261224:0930-20261224:1300", "US/Eastern")]
        # Return an expired contract first, then active front-month contract
        return [
            _make_contract_details(
                "20261224:0830-20261224:1500", "US/Central", expiry="20261218"
            ),
            _make_contract_details(
                "20261224:0830-20261224:1215", "US/Central", expiry="20270319"
            ),
        ]

    mock_ib.reqContractDetailsAsync = AsyncMock(side_effect=fake_req_details)
    service = MarketScheduleService(mock_ib)

    effective = await service.get_effective_schedule_for_order(
        "MESZ6", "FUT", target_date=date(2026, 12, 24)
    )
    assert effective.is_early_close is True
    assert effective.rth_close == datetime(2026, 12, 24, 12, 0, tzinfo=CME_TIMEZONE)


@pytest.mark.asyncio
async def test_warmup_today_skips_xetra_lazily() -> None:
    """Verifies warmup_today only queries US_EQUITY and CME_EQUITY_INDEX (never eager XETRA)."""
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = True
    queried_symbols: list[str] = []

    async def fake_req_details(contract: object) -> list[SimpleNamespace]:
        symbol = getattr(contract, "symbol", "")
        queried_symbols.append(symbol)
        return []

    mock_ib.reqContractDetailsAsync = AsyncMock(side_effect=fake_req_details)
    service = MarketScheduleService(mock_ib)
    await service.warmup_today()

    assert queried_symbols == ["SPY", "MES"]


@pytest.mark.asyncio
async def test_disconnected_ibkr_falls_back_to_deterministic_early_close() -> None:
    """When IBKR is disconnected on Dec 24, deterministic guard still enforces 13:00 ET."""
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = False
    mock_ib.reqContractDetailsAsync = AsyncMock()

    service = MarketScheduleService(mock_ib)
    schedule = await service.get_schedule("US_EQUITY", target_date=date(2026, 12, 24))

    assert schedule.source == "DETERMINISTIC_FALLBACK"
    assert schedule.is_early_close is True
    assert schedule.rth_close == datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE)
    mock_ib.reqContractDetailsAsync.assert_not_awaited()


@pytest.mark.asyncio
async def test_weekend_closed_suppresses_telegram_holiday_alert_while_weekday_holiday_notifies() -> (
    None
):
    """Saturday/Sunday CLOSED must NOT send Telegram holiday alerts; weekday holidays MUST."""
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = True
    mock_ib.reqContractDetailsAsync = AsyncMock(
        return_value=[
            _make_contract_details(
                "20261225:CLOSED;20261226:CLOSED;20261227:CLOSED",
                "US/Eastern",
            )
        ]
    )
    mock_notifier = MagicMock()
    mock_notifier.is_active = True
    mock_notifier.send_message = AsyncMock(return_value=True)

    service = MarketScheduleService(mock_ib, notifier=mock_notifier)

    # Saturday 2026-12-26 & Sunday 2026-12-27 -> closed, but NO Telegram alert
    saturday = await service.get_schedule("US_EQUITY", target_date=date(2026, 12, 26))
    sunday = await service.get_schedule("US_EQUITY", target_date=date(2026, 12, 27))
    assert saturday.is_closed is True
    assert sunday.is_closed is True
    mock_notifier.send_message.assert_not_awaited()

    # Friday 2026-12-25 (Christmas Day, weekday) -> closed AND Telegram alert sent
    friday = await service.get_schedule("US_EQUITY", target_date=date(2026, 12, 25))
    assert friday.is_closed is True
    assert mock_notifier.send_message.await_count == 1


@pytest.mark.asyncio
async def test_market_schedule_xetra_anchor_and_edge_cases() -> None:
    """Verifies XETRA anchor contract, empty details, timeouts, exceptions, and partial cache lookups."""
    from unittest.mock import patch

    from app.services.market_schedule import (
        _build_anchor_contract,
        _format_local_and_berlin_time,
        _select_contract_details_for_market,
    )

    # 1. XETRA anchor & None time formatting
    xetra_contract = _build_anchor_contract("XETRA")
    assert xetra_contract.symbol == "SAP"
    assert xetra_contract.primaryExchange == "IBIS2"
    assert _format_local_and_berlin_time(None) == "—"

    # 2. _select_contract_details_for_market edge cases
    assert (
        _select_contract_details_for_market("US_EQUITY", [], date(2026, 10, 1)) is None
    )
    blank_details = _make_contract_details("   ", "US/Eastern", expiry="20261218")
    assert (
        _select_contract_details_for_market(
            "US_EQUITY", [blank_details], date(2026, 10, 1)
        )
        is blank_details
    )
    bad_expiry = _make_contract_details(
        "20261001:0830-20261001:1500", "US/Central", expiry="BADDATE"
    )
    no_contract = SimpleNamespace(
        contract=None,
        liquidHours="20261001:0830-20261001:1500",
        timeZoneId="US/Central",
    )
    assert (
        _select_contract_details_for_market(
            "CME_EQUITY_INDEX",
            [no_contract, blank_details, bad_expiry],
            date(2026, 10, 1),
        )
        is no_contract
    )

    # 3. Timeout, generic exception, unknown timezone fallback, and unparseable liquidHours
    mock_ib = MagicMock()
    mock_ib.isConnected.return_value = True
    mock_notifier = MagicMock()
    mock_notifier.is_active = True
    mock_notifier.send_message = AsyncMock(side_effect=RuntimeError("Telegram fail"))

    service = MarketScheduleService(
        mock_ib,
        notifier=mock_notifier,
        timeout_seconds=0.1,
        fallback_retry_seconds=10.0,
    )

    # Timeout -> fallback cached
    mock_ib.reqContractDetailsAsync = AsyncMock(side_effect=TimeoutError("timeout"))
    sched_timeout = await service.get_schedule(
        "US_EQUITY", target_date=date(2026, 10, 2)
    )
    assert sched_timeout.source == "DETERMINISTIC_FALLBACK"

    # Generic error on XETRA
    mock_ib.reqContractDetailsAsync = AsyncMock(side_effect=RuntimeError("boom"))
    sched_err = await service.get_schedule("XETRA", target_date=date(2026, 10, 2))
    assert sched_err.source == "DETERMINISTIC_FALLBACK"

    # Unknown timezone + unparseable date -> fallback
    mock_ib.reqContractDetailsAsync = AsyncMock(
        return_value=[_make_contract_details("20261099:INVALID", "Mars/Olympus")]
    )
    sched_bad = await service.get_schedule(
        "CME_EQUITY_INDEX", target_date=date(2026, 10, 2)
    )
    assert sched_bad.source == "DETERMINISTIC_FALLBACK"

    # 4. Provisional fallback cache refresh after fallback_retry_seconds elapses
    with patch(
        "app.services.market_schedule.monotonic_clock.monotonic", return_value=10**9
    ):
        mock_ib.reqContractDetailsAsync = AsyncMock(
            return_value=[
                _make_contract_details("20261224:0930-20261224:1600", "US/Eastern")
            ]
        )
        # Early-close guard tightens 16:00 -> 13:00 (IBKR_PLUS_GUARD) and survives Telegram failure
        refreshed = await service.get_schedule(
            "US_EQUITY", target_date=date(2026, 12, 24)
        )
        assert refreshed.source == "IBKR_PLUS_GUARD"
        assert mock_notifier.send_message.await_count == 1

    # 5. get_cached_schedule partial cache (only US or only CME or both)
    service_partial = MarketScheduleService(mock_ib)
    assert (
        service_partial.get_cached_schedule(
            "MESZ6", "FUT", target_date=date(2026, 10, 5)
        )
        is None
    )
    mock_ib.isConnected.return_value = False
    await service_partial.get_schedule("US_EQUITY", target_date=date(2026, 10, 5))
    us_only = service_partial.get_cached_schedule(
        "MESZ6", "FUT", target_date=date(2026, 10, 5)
    )
    assert us_only is not None
    await service_partial.get_schedule(
        "CME_EQUITY_INDEX", target_date=date(2026, 10, 5)
    )
    both_cached = service_partial.get_cached_schedule(
        "MESZ6", "FUT", target_date=date(2026, 10, 5)
    )
    assert both_cached is not None

    # 6. get_effective_schedule_for_order for STK & warmup_today exception handling
    stk_sched = await service_partial.get_effective_schedule_for_order(
        "AAPL", "STK", target_date=date(2026, 10, 5)
    )
    assert stk_sched.market == "US_EQUITY"

    with patch.object(
        service_partial, "get_schedule", side_effect=RuntimeError("warmup err")
    ):
        await service_partial.warmup_today()
