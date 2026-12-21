"""
Markt-Zeitzonen und Lokalisierungshilfen für Handelszeiten.

Zentralisiert die Zuordnung von Wertpapier-Symbolen zu ihren jeweiligen
Börsen-Zeitzonen (XETRA/Europe/Berlin für '.DE'-Symbole, sonst America/New_York)
sowie die konsistente Zeitstempel-Lokalisierung.
"""

from datetime import datetime
from typing import Final
from zoneinfo import ZoneInfo

BERLIN_TIMEZONE: Final[ZoneInfo] = ZoneInfo("Europe/Berlin")
NEW_YORK_TIMEZONE: Final[ZoneInfo] = ZoneInfo("America/New_York")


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
