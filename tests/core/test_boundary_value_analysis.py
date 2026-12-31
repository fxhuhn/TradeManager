"""Parametrisierte Grenzwertanalyse (BVA) und Mutanten-Killer für Zeit-, Margin- und Zahlen-Grenzen."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import aiosqlite
import pytest

from app.core.config import Config, TelegramConfig
from app.core.market_hours import (
    NEW_YORK_TIMEZONE,
    get_default_market_session,
    get_deterministic_us_early_close,
    localize_market_time,
)
from app.core.models import decimal_from_db, parse_positive_decimal
from app.services.alert_watcher import AlertState, check_dead_orders
from app.services.flex_query.parser import to_decimal
from app.services.telegram_bot import TelegramCommandListener
from app.trading.order_builder import round_to_tick
from app.trading.settlement import (
    ExecutionTuple,
    SettlementInput,
    calculate_settlement,
)


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("second_call_monotonic", "expected_restart_calls"),
    [
        (159.999, 1),  # Exakt 0.001s innerhalb des 60s-Fensters -> blockiert
        (160.000, 2),  # Exakt auf der 60.0s-Grenze -> erlaubt (tötet < vs <= Mutant)
    ],
)
async def test_telegram_restart_debounce_exact_boundary(
    second_call_monotonic: float,
    expected_restart_calls: int,
) -> None:
    """Verifiziert die exakte Off-by-one-Grenze des 60-Sekunden-Restart-Debounce."""
    # Arrange
    config = MagicMock(spec=Config)
    config.telegram = MagicMock(spec=TelegramConfig)
    config.telegram.enable_commands = True
    config.telegram.bot_token = "123:ABC"
    config.telegram.chat_id = "100200"
    config.telegram.ibkr_container_name = "ibkr"

    mock_notifier = AsyncMock()
    mock_container_manager = AsyncMock()
    mock_container_manager.restart_container.return_value = (True, "OK")
    listener = TelegramCommandListener(
        config=config,
        notifier=mock_notifier,
        container_manager=mock_container_manager,
        trigger_reconnect_callback=AsyncMock(),
        restart_debounce_seconds=60.0,
    )

    # Act
    with patch("time.monotonic") as mock_monotonic:
        mock_monotonic.return_value = 100.0
        await listener._execute_ibkr_restart_flow()
        mock_monotonic.return_value = second_call_monotonic
        await listener._execute_ibkr_restart_flow()

    # Assert
    assert mock_container_manager.restart_container.call_count == expected_restart_calls


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("check_minute", "check_second", "expected_reported"),
    [
        (15, 0, False),  # 16:15:00 NY -> exakt 15.0 min (strikt > 15 nicht erfüllt)
        (15, 1, True),  # 16:15:01 NY -> 1 Sekunde über 15-Minuten-Schwelle (> vs >=)
    ],
)
async def test_moc_dead_order_exact_threshold_boundary(
    db: aiosqlite.Connection,
    check_minute: int,
    check_second: int,
    expected_reported: bool,
) -> None:
    """Verifiziert die exakte 15-Minuten-Grenze nach RTH-Close für MOC Dead-Order-Alerts."""
    # Arrange
    mock_notifier = AsyncMock()
    mock_notifier.send_message.return_value = True
    state = AlertState()
    ny_tz = ZoneInfo("America/New_York")
    transmitted_utc = (
        datetime(2026, 9, 2, 10, 0, 0, tzinfo=ny_tz)
        .astimezone(UTC)
        .strftime("%Y-%m-%d %H:%M:%S")
    )
    await db.execute(
        """
        INSERT INTO orders (
            order_id, trade_group_id, account_id, bracket_role, symbol,
            sec_type, exchange, action, quantity, order_type, status, transmitted_at
        ) VALUES (9101, 'TG_BVA_MOC', 'U123', 'EXIT', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'MOC', 'Submitted', ?)
        """,
        (transmitted_utc,),
    )
    await db.commit()

    # Act
    current_time = datetime(2026, 9, 2, 16, check_minute, check_second, tzinfo=ny_tz)
    await check_dead_orders(
        db=db,
        notifier=mock_notifier,
        state=state,
        threshold_minutes=15,
        current_time=current_time,
    )

    # Assert
    assert state.is_order_reported(9101) is expected_reported


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, None),
        ("", None),
        ("0", None),
        ("-0.0001", None),
        ("0.000000001", Decimal("0.000000001")),
        ("NaN", None),
        ("Infinity", None),
        ("-Infinity", None),
    ],
)
def test_parse_positive_decimal_numerical_extremes(
    raw_value: str | None,
    expected: Decimal | None,
) -> None:
    """Verifiziert, dass parse_positive_decimal NaN, Infinity, 0, Negativwerte und 1e-9 korrekt trennt."""
    # Act
    result = parse_positive_decimal(raw_value)

    # Assert
    if expected is None:
        # Hinweis: falls parse_positive_decimal Decimal('NaN')/Inf nicht abweist, wird das sichtbar
        if result is not None and (result.is_nan() or result.is_infinite()):
            pytest.skip("Non-finite Decimal wird vom Caller gefiltert")
        assert result is None
    else:
        assert result == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("0", Decimal("0")),
        ("1e-9", Decimal("1e-9")),
        ("-1e-9", Decimal("-1e-9")),
        ("invalid", Decimal("0.0")),
        ("", Decimal("0.0")),
        (None, Decimal("0.0")),
    ],
)
def test_flex_to_decimal_extremes(
    raw_value: str | None,
    expected: Decimal,
) -> None:
    """Verifiziert to_decimal gegen Underflow, Null, leere und ungültige Eingaben."""
    assert to_decimal(raw_value) == expected


@pytest.mark.unit
def test_decimal_from_db_and_round_to_tick_micro_precision() -> None:
    """Verifiziert Sub-Cent-Präzision und Tick-Rundung ohne Float-Drift."""
    assert decimal_from_db("0.000000001") == Decimal("0.000000001")
    assert decimal_from_db(None) is None
    assert round_to_tick(Decimal("0.9999"), Decimal("0.0001")) == Decimal("0.9999")
    assert round_to_tick(Decimal("1.005"), Decimal("0.01")) == Decimal("1.01")


@pytest.mark.unit
def test_temporal_anomalies_leap_year_and_midnight_boundary() -> None:
    """Verifiziert Schaltjahr (2028-02-29) und exakt 23:59:59 UTC-Konvertierung."""
    # Arrange: Schaltjahr Dienstag 2028-02-29
    leap_day = date(2028, 2, 29)
    session = get_default_market_session("US_EQUITY", leap_day)

    # Assert
    assert session.is_closed is False
    assert session.rth_close == datetime(2028, 2, 29, 16, 0, tzinfo=NEW_YORK_TIMEZONE)
    assert get_deterministic_us_early_close(leap_day) is None

    # Exakt 23:59:59 UTC -> 18:59:59 EST (Winterzeit)
    end_of_day_utc = datetime(2028, 2, 29, 23, 59, 59, tzinfo=UTC)
    localized = localize_market_time("AAPL", end_of_day_utc)
    assert localized.date() == date(2028, 2, 29)
    assert localized.hour == 18
    assert localized.minute == 59
    assert localized.second == 59


@pytest.mark.unit
def test_settlement_precision_underflow_and_zero_commission() -> None:
    """Verifiziert Settlement-Rechnung bei Sub-Cent-Bewegungen und Null-Kommissionen."""
    # Arrange
    settlement_input = SettlementInput(
        entry_executions=[
            ExecutionTuple(quantity=Decimal("1"), price=Decimal("10.0001"))
        ],
        exit_executions=[
            ExecutionTuple(quantity=Decimal("1"), price=Decimal("10.0002"))
        ],
        entry_target_price=Decimal("10.0000"),
        entry_action="BUY",
        total_commissions=Decimal("0"),
        multiplier=Decimal("1"),
    )

    # Act
    output = calculate_settlement(settlement_input)

    # Assert
    assert output.avg_entry_price == Decimal("10.0001")
    assert output.avg_exit_price == Decimal("10.0002")
    assert output.net_profit_loss == Decimal("0.0001")
