"""
Markt-Zeitzonen, Handelszeiten-Modelle und reine Parser für IBKR-Handelszeiten.

Zentralisiert die Zuordnung von Wertpapier-Symbolen zu ihren jeweiligen
Börsen-Zeitzonen (XETRA/Europe/Berlin für '.DE'-Symbole, CME/America/Chicago
für US-Index-Futures, sonst America/New_York) sowie die seiteneffektfreie
Auswertung von IBKR `liquidHours` inklusive deterministischem Early-Close-Schutz.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Final, Literal, Protocol
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

BERLIN_TIMEZONE: Final[ZoneInfo] = ZoneInfo("Europe/Berlin")
NEW_YORK_TIMEZONE: Final[ZoneInfo] = ZoneInfo("America/New_York")
CME_TIMEZONE: Final[ZoneInfo] = ZoneInfo("America/Chicago")

MarketKey = Literal["US_EQUITY", "CME_EQUITY_INDEX", "XETRA"]
ScheduleSource = Literal[
    "IBKR_CONTRACT_DETAILS",
    "IBKR_PLUS_GUARD",
    "DETERMINISTIC_FALLBACK",
]

_DEFAULT_SESSION_TIMES: Final[dict[MarketKey, tuple[time, time, ZoneInfo]]] = {
    "US_EQUITY": (time(9, 30), time(16, 0), NEW_YORK_TIMEZONE),
    "CME_EQUITY_INDEX": (time(8, 30), time(15, 0), CME_TIMEZONE),
    "XETRA": (time(9, 0), time(17, 30), BERLIN_TIMEZONE),
}

_US_EARLY_CLOSE_TIME: Final[time] = time(13, 0)
_FUTURE_MOC_ACTIVATION_OFFSET: Final[timedelta] = timedelta(minutes=1)
_LOC_GTD_CUTOFF_OFFSET: Final[timedelta] = timedelta(minutes=12)
_EOD_SUPPRESSION_OFFSET: Final[timedelta] = timedelta(minutes=15)

_IBKR_TIMEZONE_ALIASES: Final[dict[str, ZoneInfo]] = {
    "US/EASTERN": NEW_YORK_TIMEZONE,
    "AMERICA/NEW_YORK": NEW_YORK_TIMEZONE,
    "EST": NEW_YORK_TIMEZONE,
    "EDT": NEW_YORK_TIMEZONE,
    "EST5EDT": NEW_YORK_TIMEZONE,
    "US/CENTRAL": CME_TIMEZONE,
    "AMERICA/CHICAGO": CME_TIMEZONE,
    "CST": CME_TIMEZONE,
    "CDT": CME_TIMEZONE,
    "CST6CDT": CME_TIMEZONE,
    "EUROPE/BERLIN": BERLIN_TIMEZONE,
    "MET": BERLIN_TIMEZONE,
    "CET": BERLIN_TIMEZONE,
    "CEST": BERLIN_TIMEZONE,
}


@dataclass(frozen=True)
class MarketSessionSchedule:
    """Unveränderlicher Handelszeiten-Plan für einen Markt und Handelstag.

    Dient als Single Source of Truth für Future-MOC/LOC-Aktivierungen,
    Aktien-LMT-GTD-Cutoffs, EOD-Storno-Unterdrückung und Dead-Order-Watchdogs.
    """

    market: MarketKey
    trade_date: date
    timezone_name: str
    rth_open: datetime | None
    rth_close: datetime | None
    is_early_close: bool
    is_closed: bool
    source: ScheduleSource


class MarketScheduleProvider(Protocol):
    """Abstrakte Schnittstelle für den Abruf täglicher Börsen-Handelszeiten (DIP)."""

    async def get_schedule(
        self,
        market: MarketKey,
        target_date: date | None = None,
    ) -> MarketSessionSchedule:
        """Lädt oder liefert den gecachten Handelszeiten-Plan für einen Markt."""
        ...

    async def get_effective_schedule_for_order(
        self,
        symbol: str,
        sec_type: str = "STK",
        target_date: date | None = None,
    ) -> MarketSessionSchedule:
        """Ermittelt den effektiven Handelszeiten-Plan für eine konkrete Order."""
        ...

    def get_cached_schedule(
        self,
        symbol: str,
        sec_type: str = "STK",
        target_date: date | None = None,
    ) -> MarketSessionSchedule | None:
        """Nicht-blockierender Cache-Zugriff für synchrone Callbacks."""
        ...


def get_market_timezone(symbol: str | None) -> ZoneInfo:
    """Ermittelt die maßgebliche Börsen-Zeitzone für ein Wertpapier-Symbol.

    Args:
        symbol: Ticker-Symbol (z. B. 'SXRV.DE' oder 'AAPL') oder None.

    Returns:
        BERLIN_TIMEZONE für deutsche '.DE'-Symbole, sonst NEW_YORK_TIMEZONE.
    """
    if symbol and symbol.strip().upper().endswith(".DE"):
        return BERLIN_TIMEZONE
    return NEW_YORK_TIMEZONE


def get_market_key_for_symbol(
    symbol: str | None,
    sec_type: str = "STK",
) -> MarketKey:
    """Ordnet ein Symbol und einen Wertpapiertyp dem kanonischen Markt-Anker zu."""
    if (sec_type or "STK").strip().upper() == "FUT":
        return "CME_EQUITY_INDEX"
    if symbol and symbol.strip().upper().endswith(".DE"):
        return "XETRA"
    return "US_EQUITY"


def get_timezone_for_market(market: MarketKey) -> ZoneInfo:
    """Liefert die kanonische IANA-Zeitzone für einen Markt-Anker."""
    return _DEFAULT_SESSION_TIMES[market][2]


def localize_market_time(
    symbol: str | None,
    current_time: datetime | None = None,
) -> datetime:
    """Konvertiert einen Zeitstempel in die Börsen-Zeitzone des Symbols.

    Bei `current_time is None` wird die aktuelle Systemzeit in der Zielzeitzone
    ermittelt (Clock-Fallback). Naive Zeitstempel werden als bereits in der
    Zielzeitzone vorliegend interpretiert (`replace`), zeitzonenbehaftete
    Zeitstempel exakt umgerechnet (`astimezone`).

    Args:
        symbol: Ticker-Symbol zur Bestimmung der Zielzeitzone.
        current_time: Optionaler Referenzzeitpunkt (für Tests/Determinismus).

    Returns:
        Zeitzonenbehafteter `datetime`-Wert in der Börsen-Zeitzone des Symbols.
    """
    target_timezone = get_market_timezone(symbol)
    if current_time is None:
        return datetime.now(target_timezone)
    if current_time.tzinfo is None:
        return current_time.replace(tzinfo=target_timezone)
    return current_time.astimezone(target_timezone)


def normalize_ibkr_timezone(
    raw_timezone: str,
    fallback_timezone: ZoneInfo,
) -> tuple[ZoneInfo, bool]:
    """Normalisiert IBKR `timeZoneId`-Strings seiteneffektfrei auf eine `ZoneInfo`.

    Gibt `(resolved_timezone, used_fallback)` zurück, damit die Imperative Shell
    unbekannte Zeitzonen-Strings loggen kann, ohne Seiteneffekte im Core auszulösen.
    """
    cleaned = raw_timezone.strip()
    if not cleaned:
        return fallback_timezone, True

    upper_token = cleaned.split()[0].upper()
    alias_match = _IBKR_TIMEZONE_ALIASES.get(upper_token)
    if alias_match is not None:
        return alias_match, False

    try:
        return ZoneInfo(cleaned), False
    except ZoneInfoNotFoundError:
        return fallback_timezone, True


def get_deterministic_us_early_close(target_date: date) -> time | None:
    """Ermittelt deterministisch die 3 regulären US-Early-Close-Tage (13:00 ET).

    Deckt als Sicherheitsnetz ohne externe Bibliotheken die wiederkehrenden
    NYSE/NASDAQ-Halbtage ab:
    1. 3. Juli (nur wenn der 4. Juli auf Dienstag–Freitag fällt).
    2. Black Friday (Tag nach dem 4. Donnerstag im November).
    3. Heiligabend (24. Dezember, sofern Montag–Freitag).
    """
    if target_date.weekday() >= 5:
        return None

    # 1. 3. Juli: Early Close nur wenn der 4. Juli ein Werktag Di-Fr ist
    if target_date.month == 7 and target_date.day == 3:
        july_fourth_weekday = date(target_date.year, 7, 4).weekday()
        if 1 <= july_fourth_weekday <= 4:
            return _US_EARLY_CLOSE_TIME
        return None

    # 2. Tag nach Thanksgiving (4. Donnerstag im November + 1 Tag = Freitag)
    if target_date.month == 11 and target_date.weekday() == 4:
        november_first_weekday = date(target_date.year, 11, 1).weekday()
        days_until_first_thursday = (3 - november_first_weekday) % 7
        thanksgiving_day = 1 + days_until_first_thursday + 21
        if target_date.day == thanksgiving_day + 1:
            return _US_EARLY_CLOSE_TIME

    # 3. Heiligabend (24. Dezember an einem Werktag)
    if target_date.month == 12 and target_date.day == 24:
        return _US_EARLY_CLOSE_TIME

    return None


def get_default_market_session(
    market: MarketKey,
    target_date: date,
) -> MarketSessionSchedule:
    """Erstellt den deterministischen Standard-Handelsplan inklusive US-Early-Close-Guard."""
    default_open_time, default_close_time, target_timezone = _DEFAULT_SESSION_TIMES[
        market
    ]

    if target_date.weekday() >= 5:
        return MarketSessionSchedule(
            market=market,
            trade_date=target_date,
            timezone_name=target_timezone.key,
            rth_open=None,
            rth_close=None,
            is_early_close=False,
            is_closed=True,
            source="DETERMINISTIC_FALLBACK",
        )

    rth_open = datetime.combine(target_date, default_open_time, tzinfo=target_timezone)
    rth_close = datetime.combine(
        target_date, default_close_time, tzinfo=target_timezone
    )
    is_early_close = False

    if market in ("US_EQUITY", "CME_EQUITY_INDEX"):
        early_close_eastern = get_deterministic_us_early_close(target_date)
        if early_close_eastern is not None:
            early_close_dt = datetime.combine(
                target_date, early_close_eastern, tzinfo=NEW_YORK_TIMEZONE
            ).astimezone(target_timezone)
            if early_close_dt < rth_close:
                rth_close = early_close_dt
                is_early_close = True

    return MarketSessionSchedule(
        market=market,
        trade_date=target_date,
        timezone_name=target_timezone.key,
        rth_open=rth_open,
        rth_close=rth_close,
        is_early_close=is_early_close,
        is_closed=False,
        source="DETERMINISTIC_FALLBACK",
    )


def _parse_ibkr_timestamp(raw_token: str, timezone: ZoneInfo) -> datetime | None:
    """Parst ein IBKR-Zeitstempel-Token im Format 'YYYYMMDD:HHMM'."""
    cleaned = raw_token.strip()
    if len(cleaned) != 13 or cleaned[8] != ":":
        return None
    date_part = cleaned[:8]
    time_part = cleaned[9:]
    if not (date_part.isdigit() and time_part.isdigit()):
        return None
    try:
        parsed = datetime.strptime(f"{date_part}{time_part}", "%Y%m%d%H%M")
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone)


def _select_rth_segment(
    segments: list[tuple[datetime, datetime]],
    target_date: date,
) -> tuple[datetime, datetime] | None:
    """Wählt aus mehreren Tagessegmenten gezielt die reguläre Tag-Session (RTH)."""
    if not segments:
        return None
    daytime_segments = [
        segment
        for segment in segments
        if segment[0].date() == target_date and segment[0].hour < 16
    ]
    if daytime_segments:
        return daytime_segments[0]
    return segments[0]


def _extract_date_segments(
    liquid_hours: str,
    target_date_str: str,
    source_timezone: ZoneInfo,
) -> tuple[bool, list[tuple[datetime, datetime]]]:
    """Extrahiert CLOSED-Status und gültige Zeitsegmente für `target_date_str`."""
    found_closed = False
    segments: list[tuple[datetime, datetime]] = []

    for entry in liquid_hours.split(";"):
        cleaned_entry = entry.strip()
        if not cleaned_entry or not cleaned_entry.startswith(f"{target_date_str}:"):
            continue
        if cleaned_entry.upper() == f"{target_date_str}:CLOSED":
            found_closed = True
            continue
        for raw_segment in cleaned_entry.split(","):
            if "-" not in raw_segment:
                continue
            start_raw, end_raw = raw_segment.split("-", maxsplit=1)
            start_dt = _parse_ibkr_timestamp(start_raw, source_timezone)
            end_dt = _parse_ibkr_timestamp(end_raw, source_timezone)
            if start_dt is not None and end_dt is not None and end_dt > start_dt:
                segments.append((start_dt, end_dt))

    return found_closed, segments


def parse_ibkr_liquid_hours(
    market: MarketKey,
    liquid_hours: str,
    time_zone_id: str,
    target_date: date,
) -> tuple[MarketSessionSchedule | None, bool]:
    """Parst IBKR `ContractDetails.liquidHours` rein funktional für `target_date`.

    Args:
        market: Zielmarkt-Anker (`US_EQUITY`, `CME_EQUITY_INDEX`, `XETRA`).
        liquid_hours: Roher `liquidHours`-String von IBKR.
        time_zone_id: Roher `timeZoneId`-String von IBKR.
        target_date: Lokales Handelsdatum des Zielmarkts.

    Returns:
        Tupel aus `(MarketSessionSchedule | None, timezone_used_fallback)`.
        Gibt `None` zurück, wenn `liquid_hours` leer ist oder das Datum fehlt.
    """
    _, default_close_time, market_timezone = _DEFAULT_SESSION_TIMES[market]
    if not liquid_hours or not liquid_hours.strip():
        return None, False

    source_timezone, used_fallback = normalize_ibkr_timezone(
        time_zone_id, market_timezone
    )
    target_date_str = target_date.strftime("%Y%m%d")
    found_closed, segments = _extract_date_segments(
        liquid_hours, target_date_str, source_timezone
    )

    if found_closed and not segments:
        return (
            MarketSessionSchedule(
                market=market,
                trade_date=target_date,
                timezone_name=market_timezone.key,
                rth_open=None,
                rth_close=None,
                is_early_close=False,
                is_closed=True,
                source="IBKR_CONTRACT_DETAILS",
            ),
            used_fallback,
        )

    selected_segment = _select_rth_segment(segments, target_date)
    if selected_segment is None:
        return None, used_fallback

    rth_open = selected_segment[0].astimezone(market_timezone)
    rth_close = selected_segment[1].astimezone(market_timezone)
    standard_close = datetime.combine(
        target_date, default_close_time, tzinfo=market_timezone
    )
    return (
        MarketSessionSchedule(
            market=market,
            trade_date=target_date,
            timezone_name=market_timezone.key,
            rth_open=rth_open,
            rth_close=rth_close,
            is_early_close=rth_close < standard_close,
            is_closed=False,
            source="IBKR_CONTRACT_DETAILS",
        ),
        used_fallback,
    )


def merge_ibkr_with_early_close_guard(
    market: MarketKey,
    ibkr_schedule: MarketSessionSchedule | None,
    target_date: date,
) -> MarketSessionSchedule:
    """Kombiniert IBKR-Daten mit dem deterministischen Early-Close-Sicherheitsnetz.

    Defense-in-Depth:
    - Fehlt der IBKR-Plan, greift `get_default_market_session` (inkl. US-Early-Close).
    - Meldet IBKR `is_closed=True`, bleibt `is_closed=True` autoritativ.
    - Meldet IBKR an einem bekannten US-Halbtag einen späteren Schluss als `13:00 ET`,
      zieht der Guard auf `min(ibkr_close, guard_close)` und setzt `IBKR_PLUS_GUARD`.
    """
    fallback_schedule = get_default_market_session(market, target_date)
    if ibkr_schedule is None:
        return fallback_schedule
    if ibkr_schedule.is_closed or ibkr_schedule.rth_close is None:
        return ibkr_schedule

    if (
        fallback_schedule.is_early_close
        and fallback_schedule.rth_close is not None
        and fallback_schedule.rth_close < ibkr_schedule.rth_close
    ):
        return MarketSessionSchedule(
            market=market,
            trade_date=target_date,
            timezone_name=ibkr_schedule.timezone_name,
            rth_open=ibkr_schedule.rth_open,
            rth_close=fallback_schedule.rth_close,
            is_early_close=True,
            is_closed=False,
            source="IBKR_PLUS_GUARD",
        )

    return ibkr_schedule


def combine_future_effective_schedule(
    us_equity_schedule: MarketSessionSchedule,
    cme_future_schedule: MarketSessionSchedule,
) -> MarketSessionSchedule:
    """Berechnet den effektiven Future-Handelsplan aus US-ETF- und CME-RTH-Close.

    Da CME-Futures an US-Early-Close-Tagen erst um 12:15 CT anhalten, während
    der zugrunde liegende US-ETF (SPY/QQQ) bereits um 13:00 ET (= 12:00 CT) schließt,
    ist der maßgebliche Schluss `min(us_etf_close_central, cme_close_central)`.
    """
    trade_date = cme_future_schedule.trade_date
    if (
        us_equity_schedule.is_closed
        or cme_future_schedule.is_closed
        or us_equity_schedule.rth_close is None
        or cme_future_schedule.rth_close is None
    ):
        return MarketSessionSchedule(
            market="CME_EQUITY_INDEX",
            trade_date=trade_date,
            timezone_name=CME_TIMEZONE.key,
            rth_open=None,
            rth_close=None,
            is_early_close=False,
            is_closed=True,
            source=cme_future_schedule.source,
        )

    us_etf_close_central = us_equity_schedule.rth_close.astimezone(CME_TIMEZONE)
    cme_close_central = cme_future_schedule.rth_close.astimezone(CME_TIMEZONE)
    effective_close = min(us_etf_close_central, cme_close_central)

    rth_open = (
        cme_future_schedule.rth_open.astimezone(CME_TIMEZONE)
        if cme_future_schedule.rth_open is not None
        else datetime.combine(trade_date, time(8, 30), tzinfo=CME_TIMEZONE)
    )
    standard_close = datetime.combine(trade_date, time(15, 0), tzinfo=CME_TIMEZONE)

    effective_source: ScheduleSource = cme_future_schedule.source
    if us_equity_schedule.source == "IBKR_PLUS_GUARD":
        effective_source = "IBKR_PLUS_GUARD"
    elif (
        effective_source == "DETERMINISTIC_FALLBACK"
        and us_equity_schedule.source == "IBKR_CONTRACT_DETAILS"
    ):
        effective_source = "IBKR_CONTRACT_DETAILS"

    return MarketSessionSchedule(
        market="CME_EQUITY_INDEX",
        trade_date=trade_date,
        timezone_name=CME_TIMEZONE.key,
        rth_open=rth_open,
        rth_close=effective_close,
        is_early_close=effective_close < standard_close,
        is_closed=False,
        source=effective_source,
    )


def get_future_moc_activation_datetime(
    schedule: MarketSessionSchedule,
) -> datetime | None:
    """Berechnet den Future-MOC/LOC-Aktivierungszeitpunkt (`rth_close - 1 Min` in CT)."""
    if schedule.is_closed or schedule.rth_close is None:
        return None
    return schedule.rth_close.astimezone(CME_TIMEZONE) - _FUTURE_MOC_ACTIVATION_OFFSET


def get_loc_gtd_cutoff_datetime(
    schedule: MarketSessionSchedule,
) -> datetime | None:
    """Berechnet den STK-LMT-GTD-Verfallszeitpunkt (`rth_close - 12 Min`)."""
    if schedule.is_closed or schedule.rth_close is None:
        return None
    return schedule.rth_close - _LOC_GTD_CUTOFF_OFFSET


def get_eod_suppression_cutoff_datetime(
    schedule: MarketSessionSchedule,
) -> datetime | None:
    """Berechnet das EOD-Storno- und LOC-Anomalie-Fenster (`rth_close - 15 Min`)."""
    if schedule.is_closed or schedule.rth_close is None:
        return None
    return schedule.rth_close - _EOD_SUPPRESSION_OFFSET
