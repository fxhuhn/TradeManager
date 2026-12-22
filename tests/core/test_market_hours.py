"""Unit-Tests für app.core.market_hours (Börsen-Zeitzonen, Edge Cases & Mutation-Guards)."""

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
        ("\tADS.DE\n", BERLIN_TIMEZONE),
        ("AAPL", NEW_YORK_TIMEZONE),
        ("MES", NEW_YORK_TIMEZONE),
        # Mutation-Guards gegen '.DE in symbol' statt '.endswith(".DE")'
        ("SAP.DE.US", NEW_YORK_TIMEZONE),
        ("DE.AAPL", NEW_YORK_TIMEZONE),
        ("DE", NEW_YORK_TIMEZONE),
        ("", NEW_YORK_TIMEZONE),
        ("   ", NEW_YORK_TIMEZONE),
        (None, NEW_YORK_TIMEZONE),
    ],
)
def test_get_market_timezone(symbol: str | None, expected_timezone: object) -> None:
    """Ordnet ausschließlich '.DE'-Suffix Berlin und alle übrigen Fälle New York zu."""
    assert get_market_timezone(symbol) == expected_timezone


def test_localize_market_time_converts_aware_utc_to_berlin_summer() -> None:
    """Rechnet UTC-Zeitstempel korrekt in MESZ (UTC+2) um."""
    utc_time = datetime(2026, 7, 15, 15, 30, tzinfo=UTC)
    localized = localize_market_time("SXRV.DE", utc_time)

    assert localized.tzinfo == BERLIN_TIMEZONE
    assert (localized.year, localized.month, localized.day) == (2026, 7, 15)
    assert (localized.hour, localized.minute) == (17, 30)


def test_localize_market_time_converts_aware_utc_to_new_york_winter() -> None:
    """Rechnet UTC-Zeitstempel korrekt in EST (UTC-5) um."""
    utc_time = datetime(2026, 1, 15, 21, 0, tzinfo=UTC)
    localized = localize_market_time("AAPL", utc_time)

    assert localized.tzinfo == NEW_YORK_TIMEZONE
    assert (localized.year, localized.month, localized.day) == (2026, 1, 15)
    assert (localized.hour, localized.minute) == (16, 0)


def test_localize_market_time_handles_midnight_date_rollover() -> None:
    """Prüft korrekten Datumswechsel über Mitternacht in beide Richtungen."""
    # Vorwärts-Rollover: 23:30 UTC -> nächster Tag 01:30 MESZ
    utc_late = datetime(2026, 7, 15, 23, 30, tzinfo=UTC)
    berlin_next_day = localize_market_time("SXRV.DE", utc_late)
    assert (
        berlin_next_day.year,
        berlin_next_day.month,
        berlin_next_day.day,
        berlin_next_day.hour,
        berlin_next_day.minute,
    ) == (2026, 7, 16, 1, 30)

    # Rückwärts-Rollover: 02:00 UTC -> Vortag 21:00 EST
    utc_early = datetime(2026, 1, 16, 2, 0, tzinfo=UTC)
    ny_prev_day = localize_market_time("AAPL", utc_early)
    assert (
        ny_prev_day.year,
        ny_prev_day.month,
        ny_prev_day.day,
        ny_prev_day.hour,
        ny_prev_day.minute,
    ) == (2026, 1, 15, 21, 0)


def test_localize_market_time_handles_cross_timezone_and_dst_gap_week() -> None:
    """Prüft Cross-Timezone-Umrechnung inkl. US/EU-DST-Übergangswoche (5 h statt 6 h)."""
    # 18.03.2026: USA bereits EDT (UTC-4), Deutschland noch MEZ (UTC+1) -> +5 h Differenz
    ny_edt = datetime(2026, 3, 18, 15, 0, tzinfo=NEW_YORK_TIMEZONE)
    berlin_cet = localize_market_time("SAP.DE", ny_edt)
    assert berlin_cet.tzinfo == BERLIN_TIMEZONE
    assert (berlin_cet.year, berlin_cet.month, berlin_cet.day) == (2026, 3, 18)
    assert (berlin_cet.hour, berlin_cet.minute) == (20, 0)

    # Rückrichtung im Sommer: MESZ (UTC+2) -> EDT (UTC-4) -> -6 h Differenz
    berlin_cest = datetime(2026, 7, 15, 17, 30, tzinfo=BERLIN_TIMEZONE)
    ny_summer = localize_market_time("AAPL", berlin_cest)
    assert ny_summer.tzinfo == NEW_YORK_TIMEZONE
    assert (ny_summer.hour, ny_summer.minute) == (11, 30)


@pytest.mark.parametrize(
    ("symbol", "expected_timezone"),
    [
        ("SAP.DE", BERLIN_TIMEZONE),
        ("AAPL", NEW_YORK_TIMEZONE),
        ("   ", NEW_YORK_TIMEZONE),
        (None, NEW_YORK_TIMEZONE),
    ],
)
def test_localize_market_time_attaches_timezone_for_naive_datetime_without_mutating_input(
    symbol: str | None,
    expected_timezone: object,
) -> None:
    """Behandelt naive Zeitstempel als bereits lokalisiert und mutiert den Input nicht."""
    naive_time = datetime(2026, 7, 15, 17, 15)
    localized = localize_market_time(symbol, naive_time)

    assert localized.tzinfo == expected_timezone
    assert (localized.hour, localized.minute) == (17, 15)
    assert naive_time.tzinfo is None


@pytest.mark.parametrize(
    ("symbol", "expected_timezone"),
    [
        ("AAPL", NEW_YORK_TIMEZONE),
        ("SAP.DE", BERLIN_TIMEZONE),
        ("", NEW_YORK_TIMEZONE),
        (None, NEW_YORK_TIMEZONE),
    ],
)
def test_localize_market_time_uses_live_clock_fallback_when_none(
    symbol: str | None,
    expected_timezone: object,
) -> None:
    """Liefert bei current_time=None einen echten aktuellen Zeitpunkt in der Zielzeitzone."""
    before = datetime.now(UTC)
    localized = localize_market_time(symbol)
    after = datetime.now(UTC)

    assert localized.tzinfo == expected_timezone
    assert before <= localized.astimezone(UTC) <= after
