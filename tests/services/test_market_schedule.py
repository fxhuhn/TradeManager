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
