"""Unit-Tests für app.core.market_hours (Börsen-Zeitzonen & Lokalisierung)."""

from datetime import UTC, datetime

import pytest

from app.core.market_hours import (
    BERLIN_TIMEZONE,
    NEW_YORK_TIMEZONE,
    get_market_timezone,
    localize_market_time,
)


@pytest.mark.parametrize(
    ("symbol", "expected_timezone"),
    [
        ("SXRV.DE", BERLIN_TIMEZONE),
        ("  sap.de  ", BERLIN_TIMEZONE),
        ("AAPL", NEW_YORK_TIMEZONE),
        ("MES", NEW_YORK_TIMEZONE),
        ("", NEW_YORK_TIMEZONE),
        (None, NEW_YORK_TIMEZONE),
    ],
)
def test_get_market_timezone(symbol: str | None, expected_timezone: object) -> None:
    """Ordnet deutsche '.DE'-Symbole Berlin und alle übrigen New York zu."""
    assert get_market_timezone(symbol) == expected_timezone


def test_localize_market_time_converts_aware_utc_to_berlin_summer() -> None:
    """Rechnet UTC-Zeitstempel korrekt in MESZ (UTC+2) um."""
    utc_time = datetime(2026, 7, 15, 15, 30, tzinfo=UTC)
    localized = localize_market_time("SXRV.DE", utc_time)

    assert localized.tzinfo == BERLIN_TIMEZONE
    assert localized.hour == 17
    assert localized.minute == 30


def test_localize_market_time_converts_aware_utc_to_new_york_winter() -> None:
    """Rechnet UTC-Zeitstempel korrekt in EST (UTC-5) um."""
    utc_time = datetime(2026, 1, 15, 21, 0, tzinfo=UTC)
    localized = localize_market_time("AAPL", utc_time)

    assert localized.tzinfo == NEW_YORK_TIMEZONE
    assert localized.hour == 16
    assert localized.minute == 0


def test_localize_market_time_attaches_timezone_for_naive_datetime() -> None:
    """Behandelt naive Zeitstempel als bereits in der Zielzeitzone lokalisiert."""
    naive_time = datetime(2026, 7, 15, 17, 15)
    localized = localize_market_time("SAP.DE", naive_time)

    assert localized.tzinfo == BERLIN_TIMEZONE
    assert localized.hour == 17
    assert localized.minute == 15


def test_localize_market_time_uses_clock_fallback_when_none() -> None:
    """Liefert bei current_time=None einen zeitzonenbehafteten aktuellen Zeitpunkt."""
    localized_us = localize_market_time("AAPL")
    localized_de = localize_market_time("SAP.DE")

    assert localized_us.tzinfo == NEW_YORK_TIMEZONE
    assert localized_de.tzinfo == BERLIN_TIMEZONE
