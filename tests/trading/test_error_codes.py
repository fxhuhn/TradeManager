# filename: tests/trading/test_error_codes.py
"""Unit tests for TWS error code classification in app.trading.error_codes."""

from unittest.mock import MagicMock

import pytest

from app.trading.error_codes import (
    ErrorClass,
    classify_error_code,
    is_pre_market_hold_notice,
    is_trade_pre_market_held,
)


@pytest.mark.asyncio
async def test_error_code_classification() -> None:
    """TWS Error-Code Klassifizierung (INFO vs RETRIABLE vs FATAL vs RECONNECT vs CANCEL)."""
    assert classify_error_code(2104) == ErrorClass.INFO
    assert classify_error_code(2109) == ErrorClass.INFO
    assert classify_error_code(2157) == ErrorClass.INFO
    assert classify_error_code(2158) == ErrorClass.INFO
    assert classify_error_code(2161) == ErrorClass.INFO
    assert classify_error_code(10167) == ErrorClass.INFO
    assert classify_error_code(321) == ErrorClass.INFO
    assert classify_error_code(322) == ErrorClass.INFO
    assert classify_error_code(1100) == ErrorClass.RETRIABLE
    assert classify_error_code(1101) == ErrorClass.RECONNECT
    assert classify_error_code(202) == ErrorClass.CANCEL
    assert classify_error_code(9999) == ErrorClass.FATAL


@pytest.mark.parametrize(
    "code,message,expected",
    [
        (
            201,
            "Order rejected - reason:BEFORE WE CAN ACCEPT YOUR ORDER IN THIS SECURITY, PLEASE LOGIN TO CLIENT PORTAL AND VERIFY USING THE TOKEN WE EMAILED TO YOU.",
            True,
        ),
        (
            201,
            "PLEASE LOGIN TO CLIENT PORTAL AND VERIFY USING THE TOKEN WE <br>EMAILED TO YOU.",
            True,
        ),
        (0, "Please verify using the token sent to your email", True),
        (0, "verification process required in client portal", True),
        (201, "Order rejected - token required", True),
        (1100, "Connectivity between IB and Trader Workstation has been lost.", False),
        (399, "Order will not be routed until next regular trading session.", False),
        (202, "Order Canceled - reason:", False),
        (0, "Normal order fill received", False),
    ],
)
def test_is_reauthorization_error(code: int, message: str, expected: bool) -> None:
    """Verifies that is_reauthorization_error correctly flags token prompts and ignores standard errors."""
    from app.trading.error_codes import is_reauthorization_error

    assert is_reauthorization_error(code, message) is expected


def test_is_market_closed_for_symbol_xetra() -> None:
    """Verifies market close detection for German equities (.DE) at 17:30 Berlin time."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from app.trading.error_codes import is_market_closed_for_symbol

    berlin_tz = ZoneInfo("Europe/Berlin")

    # Before 17:30
    time_open = datetime(2026, 9, 2, 17, 29, 59, tzinfo=berlin_tz)
    assert is_market_closed_for_symbol("SXRV.DE", current_time=time_open) is False

    # Exactly 17:30
    time_close = datetime(2026, 9, 2, 17, 30, 0, tzinfo=berlin_tz)
    assert is_market_closed_for_symbol("SXRV.DE", current_time=time_close) is True

    # After 17:30
    time_after = datetime(2026, 9, 2, 17, 35, 0, tzinfo=berlin_tz)
    assert is_market_closed_for_symbol("SXRV.DE", current_time=time_after) is True


def test_is_market_closed_for_symbol_us() -> None:
    """Verifies market close detection for US equities at 16:00 New York time."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from app.trading.error_codes import is_market_closed_for_symbol

    ny_tz = ZoneInfo("America/New_York")

    # Before 16:00
    time_open = datetime(2026, 9, 2, 15, 59, 59, tzinfo=ny_tz)
    assert is_market_closed_for_symbol("AAPL", current_time=time_open) is False

    # Exactly 16:00
    time_close = datetime(2026, 9, 2, 16, 0, 0, tzinfo=ny_tz)
    assert is_market_closed_for_symbol("AAPL", current_time=time_close) is True

    # After 16:00
    time_after = datetime(2026, 9, 2, 16, 5, 0, tzinfo=ny_tz)
    assert is_market_closed_for_symbol("AAPL", current_time=time_after) is True


@pytest.mark.parametrize(
    "code,message,why_held,expected",
    [
        (399, "", "", True),
        (2109, "", "", True),
        (
            0,
            "Your order will not be placed at the exchange until 09:30 US/Eastern",
            "",
            True,
        ),
        (
            0,
            "",
            "Warning: your order will not be placed at the exchange until 09:30 US/Eastern",
            True,
        ),
        (
            0,
            "Order will not be routed to the exchange until market opens",
            "",
            True,
        ),
        (0, "Order submitted outside regular trading hours", "", True),
        (201, "Order rejected - insufficient funds", "", False),
        (103, "Duplicate order id", "", False),
        (0, "Regular order fill", "", False),
    ],
)
def test_is_pre_market_hold_notice(
    code: int, message: str, why_held: str, expected: bool
) -> None:
    """Verifies that is_pre_market_hold_notice correctly detects hold notices."""
    assert is_pre_market_hold_notice(code, message, why_held) is expected


def test_is_trade_pre_market_held() -> None:
    """Verifies that is_trade_pre_market_held evaluates trade logs and whyHeld properly."""

    # Trade with warning 399 only
    trade1 = MagicMock()
    trade1.orderStatus.whyHeld = ""
    log_entry1 = MagicMock()
    log_entry1.errorCode = 399
    log_entry1.message = (
        "Your order will not be placed at the exchange until 09:30 US/Eastern"
    )
    trade1.log = [log_entry1]
    assert is_trade_pre_market_held(trade1) is True

    # Trade with warning in whyHeld
    trade2 = MagicMock()
    trade2.orderStatus.whyHeld = (
        "Your order will not be placed at the exchange until 09:30 US/Eastern"
    )
    trade2.log = []
    assert is_trade_pre_market_held(trade2) is True

    # Trade with warning 399 AND real fatal error (code 201)
    trade3 = MagicMock()
    trade3.orderStatus.whyHeld = ""
    log_entry_error = MagicMock()
    log_entry_error.errorCode = 201
    log_entry_error.message = "Order rejected - insufficient margin"
    trade3.log = [log_entry1, log_entry_error]
    assert is_trade_pre_market_held(trade3) is False

    # Trade without hold indication
    trade4 = MagicMock()
    trade4.orderStatus.whyHeld = ""
    trade4.log = []
    assert is_trade_pre_market_held(trade4) is False


@pytest.mark.parametrize(
    "code,message,expected",
    [
        (
            321,
            "Error validating request.-'bC' : cause - The API interface is currently in Read-Only mode.",
            True,
        ),
        (321, "API in Read-Only mode", True),
        (0, "The API interface is currently in Read-Only mode.", True),
        (0, "API read only mode active", True),
        (321, "Please enter a local symbol or an expiry", False),
        (201, "insufficient margin", False),
        (0, "", False),
    ],
)
def test_is_read_only_error(code: int, message: str, expected: bool) -> None:
    """Verifies that is_read_only_error identifies Read-Only error strings correctly."""
    from app.trading.error_codes import is_read_only_error

    assert is_read_only_error(code, message) is expected


def test_classify_error_code_with_read_only_message() -> None:
    """Verifies that code 321 or any code with Read-Only cause is classified as FATAL."""
    read_only_msg = "Error validating request.-'bC' : cause - The API interface is currently in Read-Only mode."
    assert classify_error_code(321, read_only_msg) == ErrorClass.FATAL
    assert classify_error_code(0, "API in Read-Only mode") == ErrorClass.FATAL
    # Backward compatibility: without message, 321 remains INFO
    assert classify_error_code(321) == ErrorClass.INFO
    assert (
        classify_error_code(321, "Please enter a local symbol or an expiry")
        == ErrorClass.INFO
    )


def test_error_codes_mutant_killers_short_locate_reauth_and_market_closed() -> None:
    """Tötet Logik-Mutanten in is_short_locate_error, is_reauthorization_error und is_market_closed_for_symbol."""
    from datetime import date, datetime

    from app.core.market_hours import NEW_YORK_TIMEZONE, MarketSessionSchedule
    from app.trading.error_codes import (
        is_market_closed_for_symbol,
        is_reauthorization_error,
        is_short_locate_error,
    )

    # 1. is_short_locate_error Positiv-/Negativ-Matrix
    assert is_short_locate_error(201, "No shares available to short") is True
    assert is_short_locate_error(201, "Order rejected - hard to borrow") is True
    assert is_short_locate_error(201, "") is False
    assert is_short_locate_error(500, "Network error") is False
    assert is_short_locate_error(201, "Insufficient margin") is False

    # 2. is_reauthorization_error Positiv-/Negativ-Matrix (muss Short-Locate ausschließen)
    assert (
        is_reauthorization_error(
            201, "Please log in to Client Portal to complete verification"
        )
        is True
    )
    assert is_reauthorization_error(201, "") is False
    assert is_reauthorization_error(500, "Network error") is False
    assert is_reauthorization_error(201, "No shares available to short") is False

    # 3. is_market_closed_for_symbol: is_closed=True mit rth_close!=None UND is_closed=False mit rth_close=None
    now_ny = datetime(2026, 10, 15, 11, 0, tzinfo=NEW_YORK_TIMEZONE)
    closed_with_time = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 10, 15),
        timezone_name="America/New_York",
        rth_open=None,
        rth_close=datetime(2026, 10, 15, 16, 0, tzinfo=NEW_YORK_TIMEZONE),
        is_early_close=False,
        is_closed=True,
        source="IBKR_CONTRACT_DETAILS",
    )
    open_without_close = MarketSessionSchedule(
        market="US_EQUITY",
        trade_date=date(2026, 10, 15),
        timezone_name="America/New_York",
        rth_open=datetime(2026, 10, 15, 9, 30, tzinfo=NEW_YORK_TIMEZONE),
        rth_close=None,
        is_early_close=False,
        is_closed=False,
        source="IBKR_CONTRACT_DETAILS",
    )
    assert is_market_closed_for_symbol("AAPL", now_ny, closed_with_time) is True
    assert is_market_closed_for_symbol("AAPL", now_ny, open_without_close) is True
