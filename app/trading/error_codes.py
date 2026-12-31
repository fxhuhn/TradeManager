"""
Fehlercode-Klassifizierung für die Interactive Brokers API.

Ordnet TWS-Fehlermeldungen und Informationscodes in strukturierte Klassen ein
(INFO, RECONNECT, RETRIABLE, CANCEL, FATAL), um das automatische Fehlermanagement zu steuern.
"""

import re
from collections.abc import Iterable, Sequence
from datetime import datetime
from enum import Enum, auto
from typing import Any

from app.core.market_hours import (
    BERLIN_TIMEZONE,
    MarketSessionSchedule,
    localize_market_time,
)

_SHORT_LOCATE_REJECTED_ORDER_IDS: set[int] = set()
_MAX_TRACKED_SHORT_LOCATE_IDS = 5000


def register_short_locate_rejection(order_id: int) -> None:
    """Registriert eine wegen fehlender Short-Verfügbarkeit (Error 201/HTB) abgelehnte Order-ID."""
    if order_id == 0:
        return
    if len(_SHORT_LOCATE_REJECTED_ORDER_IDS) >= _MAX_TRACKED_SHORT_LOCATE_IDS:
        _SHORT_LOCATE_REJECTED_ORDER_IDS.clear()
    _SHORT_LOCATE_REJECTED_ORDER_IDS.add(order_id)


def consume_short_locate_rejections(order_ids: Iterable[int]) -> set[int]:
    """Entnimmt und liefert alle als Short-Locate-Rejection registrierten Order-IDs aus der Menge."""
    matched: set[int] = set()
    for order_id in order_ids:
        if order_id in _SHORT_LOCATE_REJECTED_ORDER_IDS:
            _SHORT_LOCATE_REJECTED_ORDER_IDS.discard(order_id)
            matched.add(order_id)
    return matched


def is_short_locate_error(error_code: int, error_message: str) -> bool:
    """Prüft, ob ein TWS-Fehler auf fehlende Short-Verfügbarkeit / Locate / HTB hinweist.

    Erkennt typische IBKR Error-201-Ablehnungen für Leerverkäufe (z. B.
    'This security is not available for short sale', 'No shares available to short',
    'Hard to borrow', 'locate', 'not shortable').
    """
    if not error_message:
        return False

    clean_message = re.sub(
        r"[ \t]+", " ", re.sub(r"(?i)<br\s*/?>", " ", error_message)
    ).strip()
    reason_upper = clean_message.upper()

    short_patterns = (
        "NOT AVAILABLE FOR SHORT",
        "NO SHARES AVAILABLE",
        "NOT SHORTABLE",
        "HARD TO BORROW",
        "SHORT SALE",
        "SHORTING IS NOT ALLOWED",
        "SHORT LOCATE",
        "UNABLE TO LOCATE",
        "LOCATE SHARES",
    )
    if any(pattern in reason_upper for pattern in short_patterns):
        return True

    return error_code == 201 and "SHORT" in reason_upper and "BORROW" in reason_upper


class ErrorClass(Enum):
    INFO = auto()  # Rein informativ, keine Aktion nötig
    RECONNECT = auto()  # Verbindungsabbruch/Reconnect-Events
    RETRIABLE = auto()  # Transiente Netzwerkfehler, automatischer Retry
    CANCEL = auto()  # Stornierung der Order
    FATAL = auto()  # Schwerer Fehler, Order fehlgeschlagen


def is_read_only_error(error_code: int = 0, message: str = "") -> bool:
    """Prüft, ob ein Fehlercode oder eine Nachricht auf den TWS/Gateway Read-Only Modus hinweist.

    Erkennt TWS-Meldungen wie 'The API interface is currently in Read-Only mode'
    oder 'API in Read-Only mode' (typischerweise in Verbindung mit TWS-Code 321).

    Args:
        error_code: Numerischer TWS-Fehlercode (optional).
        message: Fehlertext von TWS/Gateway.

    Returns:
        True, wenn ein Read-Only-Zustand vorliegt, sonst False.
    """
    clean_message = re.sub(
        r"[ \t]+", " ", re.sub(r"(?i)<br\s*/?>", " ", message)
    ).strip()
    reason_upper = clean_message.upper()
    return "READ-ONLY" in reason_upper or "READ ONLY" in reason_upper


def classify_error_code(code: int, message: str = "") -> ErrorClass:
    """Klassifiziert TWS-Fehlercodes in funktionale Reaktionsklassen.

    Reagiert gemäß Abschnitt 5 (Error-Code-Klassifikation).
    """
    if is_read_only_error(code, message):
        return ErrorClass.FATAL

    # 1. Informative Codes
    if code in (
        2100,
        2103,
        2104,
        2105,
        2106,
        2107,
        2108,
        2109,
        2119,
        2157,
        2158,
        2161,
        2182,
        321,
        322,
        399,
        10167,
    ):
        return ErrorClass.INFO

    # 2. Reconnect Codes
    elif code in (1101, 1102):
        return ErrorClass.RECONNECT

    # 3. Retriable Codes (Transiente API-Fehler)
    elif code in (1100, 1300, 10148, 502, 504, 162):
        return ErrorClass.RETRIABLE

    # 4. Cancel Codes (Order storniert)
    elif code in (202, 10147, 10149, 10268):
        return ErrorClass.CANCEL

    # 5. Alle anderen Codes standardmäßig als FATAL einstufen (zur Sicherheit)
    else:
        return ErrorClass.FATAL


def is_reauthorization_error(error_code: int, error_message: str) -> bool:
    """
    Prüft, ob ein Fehlercode oder eine Fehlermeldung eine 2FA/Token-Bestätigung erfordert.

    Erkennt Fehlercode 201 sowie Textbausteine wie 'LOGIN TO CLIENT PORTAL',
    'VERIFY USING THE TOKEN', 'VERIFICATION PROCESS' oder 'TOKEN' in Kombination mit 'VERIFY'.
    Schließt Short-Locate-/HTB-Ablehnungen (Error 201) strikt aus.

    Args:
        error_code: Der numerische TWS-Fehlercode.
        error_message: Die Fehlermeldung als Text.

    Returns:
        True, wenn eine Reautorisierung/Token-Bestätigung gefordert wird, sonst False.
    """
    if is_short_locate_error(error_code, error_message):
        return False

    clean_message = re.sub(
        r"[ \t]+", " ", re.sub(r"(?i)<br\s*/?>", " ", error_message)
    ).strip()
    reason_upper = clean_message.upper()

    if (
        "LOGIN TO CLIENT PORTAL" in reason_upper
        or "VERIFY USING THE TOKEN" in reason_upper
        or "VERIFICATION PROCESS" in reason_upper
        or ("TOKEN" in reason_upper and "VERIFY" in reason_upper)
    ):
        return True

    if error_code == 201 and (
        "TOKEN" in reason_upper
        or "PORTAL" in reason_upper
        or "SECURITY DEVICE" in reason_upper
        or "SECURITY CODE" in reason_upper
        or "SECURITY QUESTION" in reason_upper
    ):
        return True

    return False


def is_pre_market_hold_notice(
    error_code: int = 0,
    message: str = "",
    why_held: str = "",
) -> bool:
    """Prüft, ob ein Fehlercode, ein Statushinweis oder whyHeld auf eine vorbörsliche Order-Zurückhaltung hinweist.

    Erkennt TWS-Hinweise wie:
    - Fehlercode 399 oder 2109
    - 'will not be placed at the exchange until'
    - 'will not be routed to the exchange until'
    - 'will not be routed until next regular trading'
    - 'outside regular trading hours'
    - 'order will not be placed'
    """
    if error_code in (399, 2109):
        return True

    text_to_check = f"{message} {why_held}".lower()
    patterns = (
        "will not be placed at the exchange until",
        "will not be routed to the exchange until",
        "will not be routed until next regular trading",
        "outside regular trading hours",
        "order will not be placed",
    )
    return any(p in text_to_check for p in patterns)


def is_trade_pre_market_held(
    trade: Any, trade_log: Sequence[Any] | None = None
) -> bool:
    """Prüft, ob ein Trade-Objekt durch vorbörsliche Zurückhaltung (399/2109) gehalten wird und keine fatalen Fehler vorliegen."""
    has_hold_indication = False
    has_fatal_error = False

    # 1. whyHeld prüfen
    why_held = getattr(getattr(trade, "orderStatus", None), "whyHeld", "") or ""
    if is_pre_market_hold_notice(why_held=str(why_held)):
        has_hold_indication = True

    # 2. trade.log prüfen
    entries = trade_log if trade_log is not None else getattr(trade, "log", [])
    for entry in entries:
        code = getattr(entry, "errorCode", 0)
        msg = getattr(entry, "message", "") or ""

        if is_pre_market_hold_notice(error_code=code, message=str(msg)):
            has_hold_indication = True
        elif code != 0 and code not in (399, 2109):
            has_fatal_error = True

    return has_hold_indication and not has_fatal_error


def is_market_closed_for_symbol(
    symbol: str,
    current_time: datetime | None = None,
    session_schedule: MarketSessionSchedule | None = None,
) -> bool:
    """
    Überprüft zeitzonengenau, ob der reguläre Marktschluss für ein Wertpapier erreicht ist.

    - Deutsche Aktien (Suffix '.DE'): XETRA schließt um 17:30 Uhr Berlin-Zeit.
    - US-Aktien (Standard): NASDAQ/NYSE schließt um 16:00 Uhr New York-Zeit (22:00 Uhr Berlin-Zeit).
    - Bei übergebenem `session_schedule` werden Early-Close- und Feiertage (`is_closed`) berücksichtigt.

    Args:
        symbol: Ticker-Symbol des Wertpapiers (z. B. 'AAPL' oder 'SXRV.DE').
        current_time: Optionaler Referenzzeitpunkt (für Tests). Falls None, wird datetime.now() verwendet.
        session_schedule: Optionaler tagesaktueller Handelszeiten-Plan.

    Returns:
        True, wenn der Markt geschlossen ist oder der aktuelle Zeitpunkt gleich/nach Marktschluss liegt.
    """
    now_local = localize_market_time(symbol, current_time)
    if session_schedule is not None:
        if session_schedule.is_closed or session_schedule.rth_close is None:
            return True
        market_close = session_schedule.rth_close.astimezone(now_local.tzinfo)
        return now_local >= market_close

    if now_local.tzinfo == BERLIN_TIMEZONE:
        market_close = now_local.replace(hour=17, minute=30, second=0, microsecond=0)
    else:
        market_close = now_local.replace(hour=16, minute=0, second=0, microsecond=0)
    return now_local >= market_close
