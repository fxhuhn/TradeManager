"""Unit-Tests für app.core.market_hours (Börsen-Zeitzonen, IBKR liquidHours & Early-Close-Guards)."""

from datetime import UTC, date, datetime, time

import pytest

from app.core.market_hours import (
    BERLIN_TIMEZONE,
    CME_TIMEZONE,
    NEW_YORK_TIMEZONE,
    MarketSessionSchedule,
    combine_future_effective_schedule,
    get_default_market_session,
    get_deterministic_us_early_close,
    get_eod_suppression_cutoff_datetime,
    get_future_moc_activation_datetime,
    get_loc_gtd_cutoff_datetime,
    get_market_key_for_symbol,
    get_market_timezone,
    localize_market_time,
    merge_ibkr_with_early_close_guard,
    normalize_ibkr_timezone,
    parse_ibkr_liquid_hours,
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


def test_normalize_ibkr_timezone_aliases_and_fallback() -> None:
    """Verifies IBKR timezone aliases and pure fallback flag without side effects."""
    resolved_et, used_fb_et = normalize_ibkr_timezone("US/Eastern", CME_TIMEZONE)
    assert resolved_et == NEW_YORK_TIMEZONE
    assert used_fb_et is False

    resolved_ct, used_fb_ct = normalize_ibkr_timezone(
        "CST (Central Standard Time)", NEW_YORK_TIMEZONE
    )
    assert resolved_ct == CME_TIMEZONE
    assert used_fb_ct is False

    resolved_de, used_fb_de = normalize_ibkr_timezone("MET", NEW_YORK_TIMEZONE)
    assert resolved_de == BERLIN_TIMEZONE
    assert used_fb_de is False

    resolved_unknown, used_fb_unknown = normalize_ibkr_timezone(
        "INVALID/ZONE", NEW_YORK_TIMEZONE
    )
    assert resolved_unknown == NEW_YORK_TIMEZONE
    assert used_fb_unknown is True


def test_get_deterministic_us_early_close_all_three_holidays() -> None:
    """Verifies July 3 (Tue-Fri July 4 only), Black Friday, and Dec 24 weekday rules."""
    # Christmas Eve 2026 (Thursday) -> 13:00 ET
    assert get_deterministic_us_early_close(date(2026, 12, 24)) == time(13, 0)
    # Christmas Eve 2028 (Sunday) -> None (weekend)
    assert get_deterministic_us_early_close(date(2028, 12, 24)) is None

    # Black Friday 2026 (Nov 27, day after 4th Thursday Nov 26) -> 13:00 ET
    assert get_deterministic_us_early_close(date(2026, 11, 27)) == time(13, 0)
    assert get_deterministic_us_early_close(date(2026, 11, 20)) is None

    # July 3, 2025 (July 4 is Friday) -> 13:00 ET
    assert get_deterministic_us_early_close(date(2025, 7, 3)) == time(13, 0)
    # July 3, 2026 (July 4 is Saturday -> July 3 is observed full holiday, not early close)
    assert get_deterministic_us_early_close(date(2026, 7, 3)) is None


def test_parse_ibkr_liquid_hours_early_close_and_closed() -> None:
    """Verifies parsing of IBKR liquidHours for Early Close and CLOSED days."""
    liquid_hours = "20261224:0930-20261224:1300;20261225:CLOSED"

    schedule_eve, tz_fb = parse_ibkr_liquid_hours(
        market="US_EQUITY",
        liquid_hours=liquid_hours,
        time_zone_id="US/Eastern",
        target_date=date(2026, 12, 24),
    )
    assert tz_fb is False
    assert schedule_eve is not None
    assert schedule_eve.is_closed is False
    assert schedule_eve.is_early_close is True
    assert schedule_eve.rth_open == datetime(
        2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE
    )
    assert schedule_eve.rth_close == datetime(
        2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE
    )

    schedule_xmas, _ = parse_ibkr_liquid_hours(
        market="US_EQUITY",
        liquid_hours=liquid_hours,
        time_zone_id="US/Eastern",
        target_date=date(2026, 12, 25),
    )
    assert schedule_xmas is not None
    assert schedule_xmas.is_closed is True
    assert schedule_xmas.rth_close is None


def test_parse_ibkr_liquid_hours_ignores_cme_evening_reopen_segment() -> None:
    """Verifies multi-segment CME hours select the RTH daytime session, not 17:00 reopen."""
    liquid_hours = "20261224:0830-20261224:1215,20261224:1700-20261224:2359"
    schedule, _ = parse_ibkr_liquid_hours(
        market="CME_EQUITY_INDEX",
        liquid_hours=liquid_hours,
        time_zone_id="US/Central",
        target_date=date(2026, 12, 24),
    )
    assert schedule is not None
    assert schedule.is_early_close is True
    assert schedule.rth_close == datetime(2026, 12, 24, 12, 15, tzinfo=CME_TIMEZONE)


def test_merge_ibkr_with_early_close_guard_tightens_stale_ibkr_close() -> None:
    """If IBKR mistakenly reports 16:00 ET on Dec 24, deterministic guard tightens to 13:00 ET."""
    stale_ibkr = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 16, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=False,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    merged = merge_ibkr_with_early_close_guard(
        "US_EQUITY", stale_ibkr, date(2026, 12, 24)
    )
    assert merged.source == "IBKR_PLUS_GUARD"
    assert merged.is_early_close is True
    assert merged.rth_close == datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE)


def test_combine_future_effective_schedule_takes_min_of_etf_and_cme() -> None:
    """On Dec 24, SPY closes 13:00 ET (12:00 CT) while CME halts 12:15 CT -> effective 12:00 CT."""
    us_schedule = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    cme_schedule = MarketSessionSchedule(
        market="CME_EQUITY_INDEX",
        trade_date=date(2026, 12, 24),
        timezone_name="America/Chicago",
        rth_open=datetime(2026, 12, 24, 8, 30, tzinfo=CME_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 12, 15, tzinfo=CME_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    effective = combine_future_effective_schedule(us_schedule, cme_schedule)
    assert effective.is_closed is False
    assert effective.is_early_close is True
    assert effective.rth_close == datetime(2026, 12, 24, 12, 0, tzinfo=CME_TIMEZONE)
    assert get_future_moc_activation_datetime(effective) == datetime(
        2026, 12, 24, 11, 59, tzinfo=CME_TIMEZONE
    )
    assert get_loc_gtd_cutoff_datetime(us_schedule) == datetime(
        2026, 12, 24, 12, 48, tzinfo=NEW_YORK_TIMEZONE
    )
    assert get_eod_suppression_cutoff_datetime(us_schedule) == datetime(
        2026, 12, 24, 12, 45, tzinfo=NEW_YORK_TIMEZONE
    )


def test_get_market_key_for_symbol_and_default_weekend() -> None:
    """Verifies symbol-to-market mapping and weekend CLOSED fallback."""
    assert get_market_key_for_symbol("MESZ6", "FUT") == "CME_EQUITY_INDEX"
    assert get_market_key_for_symbol("SAP.DE", "STK") == "XETRA"
    assert get_market_key_for_symbol("AAPL", "STK") == "US_EQUITY"

    saturday = get_default_market_session("US_EQUITY", date(2026, 12, 26))
    assert saturday.is_closed is True
    assert get_loc_gtd_cutoff_datetime(saturday) is None
    assert get_future_moc_activation_datetime(saturday) is None
    assert get_eod_suppression_cutoff_datetime(saturday) is None


def test_market_hours_edge_branches_and_combine_closed_sources() -> None:
    """Deckt leere liquidHours, ungültige Segmente und combine_future_effective_schedule Randfälle ab."""
    # 1. Empty / whitespace liquid_hours
    assert parse_ibkr_liquid_hours(
        "US_EQUITY", "", "US/Eastern", date(2026, 10, 1)
    ) == (
        None,
        False,
    )
    assert parse_ibkr_liquid_hours(
        "US_EQUITY", "   ", "US/Eastern", date(2026, 10, 1)
    ) == (None, False)

    # 2. Malformed segment & end <= start segment ignored
    sched, _ = parse_ibkr_liquid_hours(
        "US_EQUITY",
        "20261001:1600-20261001:0930;20261001:BAD-20261001:BAD;20261001:NO_HYPHEN",
        "US/Eastern",
        date(2026, 10, 1),
    )
    assert sched is None

    # 3. combine_future_effective_schedule when only ONE side has rth_close=None
    open_cme = MarketSessionSchedule(
        market="CME_EQUITY_INDEX",
        trade_date=date(2026, 12, 24),
        timezone_name="America/Chicago",
        rth_open=datetime(2026, 12, 24, 8, 30, tzinfo=CME_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 15, 0, tzinfo=CME_TIMEZONE),
        is_early_close=False,
        is_closed=False,
        source="DETERMINISTIC_FALLBACK",
    )
    none_close_us = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=None,
        rth_close=None,
        is_early_close=False,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    closed_combined = combine_future_effective_schedule(none_close_us, open_cme)
    assert closed_combined.is_closed is True
    assert closed_combined.rth_close is None

    # 4. Source propagation: IBKR_PLUS_GUARD & DETERMINISTIC_FALLBACK -> IBKR_CONTRACT_DETAILS
    us_guard = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_PLUS_GUARD",
    )
    assert (
        combine_future_effective_schedule(us_guard, open_cme).source
        == "IBKR_PLUS_GUARD"
    )

    us_ibkr = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 12, 24, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=True,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    assert (
        combine_future_effective_schedule(us_ibkr, open_cme).source
        == "IBKR_CONTRACT_DETAILS"
    )


def test_market_hours_mutant_killers_fields_guard_and_rth_segment() -> None:
    """Tötet Dataclass-Feld-, Early-Close-Guard- und _select_rth_segment-Mutanten."""
    from app.core.market_hours import _select_rth_segment

    # 1. Vollständige Feldprüfung auf get_default_market_session & combine_future_effective_schedule
    normal_day = date(2026, 10, 15)
    us_default = get_default_market_session("US_EQUITY", normal_day)
    assert us_default.market == "US_EQUITY"
    assert us_default.trade_date == normal_day
    assert us_default.timezone_name == "America/New_York"
    assert us_default.rth_open == datetime(
        2026, 10, 15, 9, 30, tzinfo=NEW_YORK_TIMEZONE
    )
    assert us_default.rth_close == datetime(
        2026, 10, 15, 16, 0, tzinfo=NEW_YORK_TIMEZONE
    )
    assert us_default.is_early_close is False
    assert us_default.is_closed is False
    assert us_default.source == "DETERMINISTIC_FALLBACK"

    cme_default = get_default_market_session("CME_EQUITY_INDEX", normal_day)
    combined_normal = combine_future_effective_schedule(us_default, cme_default)
    assert combined_normal.market == "CME_EQUITY_INDEX"
    assert combined_normal.trade_date == normal_day
    assert combined_normal.timezone_name == "America/Chicago"
    assert combined_normal.rth_open == datetime(
        2026, 10, 15, 8, 30, tzinfo=CME_TIMEZONE
    )
    assert combined_normal.rth_close == datetime(
        2026, 10, 15, 15, 0, tzinfo=CME_TIMEZONE
    )
    assert combined_normal.is_early_close is False
    assert combined_normal.is_closed is False

    # 2. merge_ibkr_with_early_close_guard: Normaltag unverändert + is_closed vs rth_close=None
    ibkr_normal = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=normal_day,
        timezone_name="America/New_York",
        rth_open=datetime(2026, 10, 15, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=datetime(2026, 10, 15, 16, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=False,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    merged_normal = merge_ibkr_with_early_close_guard(
        "US_EQUITY", ibkr_normal, normal_day
    )
    assert merged_normal == ibkr_normal

    ibkr_closed_with_close = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 12, 24),
        timezone_name="America/New_York",
        rth_open=None,
        rth_close=datetime(2026, 12, 24, 13, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=False,
        is_closed=True,
        source="IBKR_CONTRACT_DETAILS",
    )
    assert (
        merge_ibkr_with_early_close_guard(
            "US_EQUITY", ibkr_closed_with_close, date(2026, 12, 24)
        ).is_closed
        is True
    )

    # 3. _select_rth_segment: Overnight-Segment (Start Vortag, Ende target_date) vs 15:59 vs 16:00
    overnight_seg = (
        datetime(2026, 10, 14, 17, 0, tzinfo=CME_TIMEZONE),
        datetime(2026, 10, 15, 8, 30, tzinfo=CME_TIMEZONE),
    )
    evening_reopen_16 = (
        datetime(2026, 10, 15, 16, 0, tzinfo=CME_TIMEZONE),
        datetime(2026, 10, 15, 23, 0, tzinfo=CME_TIMEZONE),
    )
    day_seg_15 = (
        datetime(2026, 10, 15, 15, 0, tzinfo=CME_TIMEZONE),
        datetime(2026, 10, 15, 15, 59, tzinfo=CME_TIMEZONE),
    )
    assert (
        _select_rth_segment([overnight_seg, evening_reopen_16, day_seg_15], normal_day)
        == day_seg_15
    )
