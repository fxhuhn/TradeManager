# filename: tests/trading/test_order_builder.py
"""Unit tests for symbol normalization, contract creation, and order building in app.trading.order_builder."""

from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from app.core.models import OrderRow
from app.trading.order_builder import (
    build_order,
    get_tick_size,
    make_contract_by_type,
    make_contract_for_order,
    make_stock_contract,
    normalize_routing_exchange,
    normalize_symbol,
    round_to_tick,
    symbols_match,
)
from app.trading.recovery import _get_live_net_position_qty
from app.trading.worker import _get_live_position_quantity


def test_normalize_symbol_strips_dot_de_suffix() -> None:
    """Verifies that normalize_symbol removes .DE suffix and upper-cases ticker."""
    assert normalize_symbol("SXRV.DE") == "SXRV"
    assert normalize_symbol("sxrv.de") == "SXRV"
    assert normalize_symbol("  sxrv.de  ") == "SXRV"


def test_normalize_symbol_preserves_standard_symbols() -> None:
    """Verifies that normalize_symbol preserves tickers without exchange suffixes."""
    assert normalize_symbol("AAPL") == "AAPL"
    assert normalize_symbol("msft") == "MSFT"


def test_normalize_symbol_converts_us_share_class_separators() -> None:
    """Verifies that normalize_symbol converts hyphens and dots in US share classes to spaces."""
    assert normalize_symbol("BF-B") == "BF B"
    assert normalize_symbol("BF.B") == "BF B"
    assert normalize_symbol("BRK-B") == "BRK B"
    assert normalize_symbol("BRK.B") == "BRK B"
    assert normalize_symbol("  bf-b  ") == "BF B"


def test_symbols_match_identical_and_case_insensitive() -> None:
    """Verifies that symbols_match handles identical and mixed-case symbols."""
    assert symbols_match("AAPL", "AAPL") is True
    assert symbols_match("aapl", "AAPL") is True
    assert symbols_match("MSFT", "msft") is True


def test_symbols_match_with_exchange_suffixes() -> None:
    """Verifies that symbols_match correctly equates symbols with .DE suffix to clean symbols."""
    assert symbols_match("SXRV", "SXRV.DE") is True
    assert symbols_match("SXRV.DE", "SXRV") is True
    assert symbols_match("sxrv", "SXRV.DE") is True


def test_symbols_match_with_share_classes() -> None:
    """Verifies that symbols_match matches US share classes with dots, hyphens, and spaces."""
    assert symbols_match("BRK B", "BRK.B") is True
    assert symbols_match("BRK-B", "BRK B") is True
    assert symbols_match("BF-B", "BF.B") is True


def test_symbols_match_with_different_symbols() -> None:
    """Verifies that symbols_match returns False for distinct symbols."""
    assert symbols_match("AAPL", "MSFT") is False
    assert symbols_match("SXRV.DE", "EXS1.DE") is False
    assert symbols_match("BRK.A", "BRK.B") is False


def test_symbols_match_with_cme_future_roots_and_contracts() -> None:
    """Verifies that symbols_match connects CME future roots to concrete contracts."""
    # Symmetrical root-to-contract matching
    assert symbols_match("MNQ", "MNQZ6") is True
    assert symbols_match("MNQZ6", "MNQ") is True
    assert symbols_match("MES", "MESU6") is True
    assert symbols_match("MESU6", "MES") is True
    assert symbols_match("M2K", "M2KZ6") is True
    assert symbols_match("MYM", "MYMH7") is True
    assert symbols_match("NQ", "NQZ26") is True
    assert symbols_match("ES", "ESZ6") is True
    assert symbols_match("RTY", "RTYM7") is True
    assert symbols_match("YM", "YMZ6") is True

    # Case insensitivity
    assert symbols_match("mnq", "MNQZ6") is True
    assert symbols_match("MNQ", "mnqz6") is True


def test_symbols_match_with_local_symbol() -> None:
    """Verifies that symbols_match evaluates optional local_symbol_a parameter."""
    assert symbols_match("MNQ", "MNQZ6", local_symbol_a="MNQZ6") is True
    assert symbols_match("UNKNOWN", "MNQZ6", local_symbol_a="MNQZ6") is True
    assert symbols_match("MNQ", "MNQU6", local_symbol_a="MNQU6") is True


def test_symbols_match_with_future_mismatches() -> None:
    """Verifies that symbols_match rejects mismatched future contracts and non-futures."""
    # Different contracts where neither is root
    assert symbols_match("MNQZ6", "MNQU6") is False
    # Cross-product of different roots
    assert symbols_match("MNQ", "MESZ6") is False
    assert symbols_match("ES", "NQZ6") is False
    # Root followed only by non-digits
    assert symbols_match("MNQ", "MNQABC") is False


def test_symbols_match_with_none_or_empty() -> None:
    """Verifies that symbols_match returns True when either argument is None or empty."""
    assert symbols_match(None, "AAPL") is True
    assert symbols_match("AAPL", None) is True
    assert symbols_match(None, None) is True
    assert symbols_match("", "AAPL") is True


def test_make_stock_contract_with_dot_de_suffix() -> None:
    """Verifies that make_stock_contract configures XETRA parameters for .DE symbols."""
    contract = make_stock_contract("SXRV.DE")
    assert contract.symbol == "SXRV"
    assert contract.secType == "STK"
    assert contract.exchange == "SMART"
    assert contract.currency == "EUR"
    assert contract.primaryExchange == "IBIS2"


def test_make_stock_contract_for_us_stock() -> None:
    """Verifies that make_stock_contract configures USD SMART routing for US symbols."""
    contract = make_stock_contract("AAPL")
    assert contract.symbol == "AAPL"
    assert contract.secType == "STK"
    assert contract.exchange == "SMART"
    assert contract.currency == "USD"


def test_make_stock_contract_for_us_share_class() -> None:
    """Verifies that make_stock_contract normalizes US share class symbol BF-B to BF B."""
    contract = make_stock_contract("BF-B")
    assert contract.symbol == "BF B"
    assert contract.secType == "STK"
    assert contract.exchange == "SMART"
    assert contract.currency == "USD"


def test_get_live_position_quantity_matches_dot_de_symbol() -> None:
    """Verifies that _get_live_position_quantity matches DB symbol SXRV.DE against IBKR position SXRV."""
    mock_position = MagicMock()
    mock_position.account = "ACCOUNT_123"
    mock_position.contract.symbol = "SXRV"
    mock_position.position = 5.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    quantity = _get_live_position_quantity(mock_ib, "ACCOUNT_123", "SXRV.DE")
    assert quantity == Decimal("5.0")


def test_has_live_position_matches_dot_de_symbol() -> None:
    """Verifies that _has_live_position returns True when matching SXRV.DE against IBKR position SXRV."""
    mock_position = MagicMock()
    mock_position.account = "ACCOUNT_123"
    mock_position.contract.symbol = "SXRV"
    mock_position.position = 5.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    assert _get_live_net_position_qty(mock_ib, "ACCOUNT_123", "SXRV.DE") != Decimal("0")
    assert _get_live_net_position_qty(mock_ib, "ACCOUNT_999", "SXRV.DE") == Decimal("0")


def test_get_live_position_quantity_matches_future_local_symbol() -> None:
    """Verifies that _get_live_position_quantity matches resolved localSymbol MNQU6 against IBKR position MNQ."""
    mock_position = MagicMock()
    mock_position.account = "DU123456"
    mock_position.contract.symbol = "MNQ"
    mock_position.contract.localSymbol = "MNQU6"
    mock_position.position = 1.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    # Matching via localSymbol
    quantity_local = _get_live_position_quantity(mock_ib, "DU123456", "MNQU6")
    assert quantity_local == Decimal("1.0")

    # Matching via root symbol
    quantity_root = _get_live_position_quantity(mock_ib, "DU123456", "MNQ")
    assert quantity_root == Decimal("1.0")

    # Mismatched symbol returns 0.0
    quantity_other = _get_live_position_quantity(mock_ib, "DU123456", "ES")
    assert quantity_other == Decimal("0.0")


def test_has_live_position_matches_future_local_symbol() -> None:
    """Verifies that _has_live_position returns True for future localSymbol MNQU6."""
    mock_position = MagicMock()
    mock_position.account = "DU123456"
    mock_position.contract.symbol = "MNQ"
    mock_position.contract.localSymbol = "MNQU6"
    mock_position.position = 1.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [mock_position]

    assert _get_live_net_position_qty(mock_ib, "DU123456", "MNQU6") != Decimal("0")
    assert _get_live_net_position_qty(mock_ib, "DU123456", "MNQ") != Decimal("0")
    assert _get_live_net_position_qty(mock_ib, "DU123456", "ES") == Decimal("0")


@pytest.mark.parametrize(
    "symbol, price, expected_tick_size",
    [
        ("SXRV.DE", Decimal("55000.00"), Decimal("10.0")),
        ("SXRV.DE", Decimal("25000.00"), Decimal("5.0")),
        ("SXRV.DE", Decimal("12000.00"), Decimal("2.0")),
        ("SXRV.DE", Decimal("6000.00"), Decimal("1.0")),
        ("SXRV.DE", Decimal("3000.00"), Decimal("0.5")),
        ("SXRV.DE", Decimal("1500.00"), Decimal("0.2")),
        ("SXRV.DE", Decimal("600.00"), Decimal("0.1")),
        ("SXRV.DE", Decimal("300.00"), Decimal("0.05")),
        ("SXRV.DE", Decimal("150.00"), Decimal("0.02")),
        ("SXRV.DE", Decimal("60.00"), Decimal("0.01")),
        ("SXRV.DE", Decimal("30.00"), Decimal("0.005")),
        ("SXRV.DE", Decimal("15.00"), Decimal("0.002")),
        ("SXRV.DE", Decimal("6.00"), Decimal("0.001")),
        ("SXRV.DE", Decimal("3.00"), Decimal("0.0005")),
        ("SXRV.DE", Decimal("1.50"), Decimal("0.0002")),
        ("SXRV.DE", Decimal("0.50"), Decimal("0.0001")),
        ("AAPL", Decimal("150.25"), Decimal("0.01")),
        ("MSFT", Decimal("400.00"), Decimal("0.01")),
    ],
)
def test_get_tick_size_returns_correct_decimal_tick_size(
    symbol: str, price: Decimal, expected_tick_size: Decimal
) -> None:
    """Verifies that get_tick_size returns exact Decimal tick sizes across liquidity bands."""
    actual_tick_size = get_tick_size(symbol, price)
    assert actual_tick_size == expected_tick_size
    assert isinstance(actual_tick_size, Decimal)


@pytest.mark.parametrize(
    "price, tick_size, expected_rounded_price",
    [
        (Decimal("100.0049"), Decimal("0.01"), Decimal("100.00")),
        (Decimal("100.0050"), Decimal("0.01"), Decimal("100.01")),
        (Decimal("100.0070"), Decimal("0.01"), Decimal("100.01")),
        (Decimal("50004.99"), Decimal("10.0"), Decimal("50000.00")),
        (Decimal("50005.00"), Decimal("10.0"), Decimal("50010.00")),
        (Decimal("123.456"), Decimal("0.05"), Decimal("123.45")),
        (Decimal("123.480"), Decimal("0.05"), Decimal("123.50")),
    ],
)
def test_round_to_tick_snaps_price_with_half_up_rounding(
    price: Decimal, tick_size: Decimal, expected_rounded_price: Decimal
) -> None:
    """Verifies that round_to_tick correctly quantizes Decimal prices using ROUND_HALF_UP."""
    actual_rounded_price = round_to_tick(price, tick_size)
    assert actual_rounded_price == expected_rounded_price
    assert isinstance(actual_rounded_price, Decimal)


@pytest.mark.asyncio
async def test_order_builder_order_ref() -> None:
    """Verify that build_order() correctly sets the TWS orderRef field to the strategy name."""
    order_row = OrderRow(
        order_id=42,
        perm_id=None,
        parent_id=None,
        trade_group_id="G1",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=100,
        order_type="LMT",
        target_price=Decimal("180.0"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_order = build_order(order_row)
    assert tws_order.orderRef == "NDXMomentum"


def test_build_order_rounds_price_to_tick_size() -> None:
    """Verify that build_order() rounds prices to correct tick sizes for .DE and US symbols."""
    # 1. SXRV.DE (price >= 100 -> tick size 0.05)
    order_row_de = OrderRow(
        order_id=647,
        perm_id=None,
        parent_id=None,
        trade_group_id="G1",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="SXRV.DE",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=5,
        order_type="LMT",
        target_price=Decimal("1473.91"),
        tif="DAY",
        strategy_name="TwoPercent",
        status="Created",
    )
    tws_order_de = build_order(order_row_de)
    assert tws_order_de.lmtPrice == 1474.00

    # 2. AAPL (US stock -> tick size 0.01)
    order_row_us = OrderRow(
        order_id=42,
        perm_id=None,
        parent_id=None,
        trade_group_id="G1",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=100,
        order_type="LMT",
        target_price=Decimal("180.123"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_order_us = build_order(order_row_us)
    assert tws_order_us.lmtPrice == 180.12


@pytest.mark.parametrize(
    "symbol, price, expected_tick",
    [
        ("SXRV.DE", 55000.0, 10.0),
        ("SXRV.DE", 25000.0, 5.0),
        ("SXRV.DE", 12000.0, 2.0),
        ("SXRV.DE", 6000.0, 1.0),
        ("SXRV.DE", 3000.0, 0.5),
        ("SXRV.DE", 1500.0, 0.2),
        ("SXRV.DE", 600.0, 0.1),
        ("SXRV.DE", 300.0, 0.05),
        ("SXRV.DE", 150.0, 0.02),
        ("SXRV.DE", 60.0, 0.01),
        ("SXRV.DE", 30.0, 0.005),
        ("SXRV.DE", 15.0, 0.002),
        ("SXRV.DE", 6.0, 0.001),
        ("SXRV.DE", 3.0, 0.0005),
        ("SXRV.DE", 1.5, 0.0002),
        ("SXRV.DE", 0.5, 0.0001),
        ("AAPL", 150.0, 0.01),
    ],
)
def test_get_tick_size_all_brackets(
    symbol: str, price: float, expected_tick: float
) -> None:
    """Verifiziert die korrekte Ermittlung der Tick-Größe für alle Preisstufen."""
    actual_tick = float(get_tick_size(symbol, Decimal(str(price))))
    assert actual_tick == expected_tick


def test_build_order_stp_and_oca_type_1() -> None:
    """Verifies build_order handles STP orderType, auxPrice rounding, and ocaType=1 for SL bracket role."""
    from app.trading.order_builder import extract_transmitted_price

    order_row = OrderRow(
        order_id=50,
        perm_id=None,
        parent_id=10,
        trade_group_id="G2",
        account_id="A1",
        bracket_role="SL",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=50,
        order_type="STP",
        target_price=Decimal("175.456"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_order = build_order(order_row)
    assert tws_order.orderType == "STP"
    assert tws_order.auxPrice == 175.46
    assert tws_order.ocaGroup == "OCA_G2_v4"
    assert tws_order.ocaType == 1

    extracted_price = extract_transmitted_price(tws_order)
    assert extracted_price == Decimal("175.46")


def test_build_order_unknown_order_type() -> None:
    """Verifies build_order handles unknown orderType gracefully."""
    order_row = OrderRow(
        order_id=51,
        perm_id=None,
        parent_id=None,
        trade_group_id="G3",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="FOOBAR",
        target_price=Decimal("100.00"),
        tif="GTC",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_order = build_order(order_row)
    assert tws_order.orderType == "FOOBAR"
    assert tws_order.lmtPrice > 1e300


def test_build_order_mkt_moc_and_extract_none() -> None:
    """Verifies build_order handles MKT and MOC orderTypes, and extract_transmitted_price returns None when no price is set."""
    from app.trading.order_builder import extract_transmitted_price

    # MKT order
    order_row_mkt = OrderRow(
        order_id=52,
        perm_id=None,
        parent_id=None,
        trade_group_id="G4",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="MKT",
        target_price=None,
        tif="DAY",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_mkt = build_order(order_row_mkt)
    assert tws_mkt.orderType == "MKT"
    assert extract_transmitted_price(tws_mkt) is None

    # MOC order with SL bracket role (tests ocaType = 3 via orderType in ("LOC", "MOC"))
    order_row_moc = OrderRow(
        order_id=53,
        perm_id=None,
        parent_id=10,
        trade_group_id="G4",
        account_id="A1",
        bracket_role="SL",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="MOC",
        target_price=None,
        tif="DAY",
        strategy_name="NDXMomentum",
        status="Created",
    )
    tws_moc = build_order(order_row_moc)
    assert tws_moc.orderType == "MOC"
    assert tws_moc.ocaType == 3

    # LMT order with lmtPrice = 150.0 returns Decimal("150.0")
    from ib_async import Order

    lmt_valid = Order(orderType="LMT", lmtPrice=150.0)
    assert extract_transmitted_price(lmt_valid) == Decimal("150.0")

    # LMT order with lmtPrice = 0.0 returns None
    lmt_zero = Order(orderType="LMT", lmtPrice=0.0)
    assert extract_transmitted_price(lmt_zero) is None


def test_make_contract_by_type_stock() -> None:
    """Verifies that make_contract_by_type constructs Stock contract for STK sec_type."""
    from ib_async import Stock

    contract = make_contract_by_type("AAPL", sec_type="STK", exchange="SMART")
    assert isinstance(contract, Stock)
    assert contract.symbol == "AAPL"
    assert contract.exchange == "SMART"
    assert contract.currency == "USD"


def test_make_contract_by_type_german_stock() -> None:
    """Verifies that make_contract_by_type constructs Stock contract with IBIS2 for .DE ticker."""
    from ib_async import Stock

    contract = make_contract_by_type("SAP.DE", sec_type="STK", exchange="SMART")
    assert isinstance(contract, Stock)
    assert contract.symbol == "SAP"
    assert contract.exchange == "SMART"
    assert contract.currency == "EUR"
    assert contract.primaryExchange == "IBIS2"


def test_make_contract_by_type_future() -> None:
    """Verifies that make_contract_by_type constructs Future contract for FUT sec_type."""
    from ib_async import Future

    contract = make_contract_by_type("MNQU6", sec_type="FUT", exchange="CME")
    assert isinstance(contract, Future)
    assert contract.localSymbol == "MNQU6"
    assert contract.exchange == "CME"
    assert contract.currency == "USD"


def test_make_contract_for_order_delegates_to_make_contract_by_type() -> None:
    """Verifies that make_contract_for_order delegates correctly for STK and FUT."""
    from ib_async import Future, Stock

    stk_order = OrderRow(
        order_id=1,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG1",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="MSFT",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=5,
        order_type="MKT",
        target_price=None,
        tif="DAY",
        strategy_name="Strat",
        status="Created",
    )
    fut_order = OrderRow(
        order_id=2,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG2",
        account_id="A1",
        bracket_role="ENTRY",
        symbol="MNQZ6",
        sec_type="FUT",
        exchange="CME",
        action="BUY",
        quantity=1,
        order_type="MKT",
        target_price=None,
        tif="DAY",
        strategy_name="Strat",
        status="Created",
    )
    stk_contract = make_contract_for_order(stk_order)
    fut_contract = make_contract_for_order(fut_order)
    assert isinstance(stk_contract, Stock)
    assert stk_contract.symbol == "MSFT"
    assert isinstance(fut_contract, Future)
    assert fut_contract.localSymbol == "MNQZ6"
    assert fut_contract.exchange == "CME"


def test_get_tick_size_futures_explicit_and_by_prefix() -> None:
    """Verifies that get_tick_size returns 0.25 for FUT sec_type and CME futures prefixes."""
    assert get_tick_size("UNKNOWN", Decimal("100.0"), sec_type="FUT") == Decimal("0.25")
    assert get_tick_size("MNQU6", Decimal("100.0"), sec_type="STK") == Decimal("0.25")
    assert get_tick_size("MESZ6", Decimal("100.0")) == Decimal("0.25")
    assert get_tick_size("M2KZ6", Decimal("100.0")) == Decimal("0.25")
    assert get_tick_size("MYMZ6", Decimal("100.0")) == Decimal("0.25")


def test_get_tick_size_xetra_below_lowest_table_bound() -> None:
    """Verifies that get_tick_size returns minimum tick size for German stocks below 1.0."""
    assert get_tick_size("PENNY.DE", Decimal("0.50")) == Decimal("0.0001")
    assert get_tick_size("PENNY.DE", 0.10) == Decimal("0.0001")


def test_extract_transmitted_price_various_order_types() -> None:
    """Verifies extract_transmitted_price extraction across LMT, STP, and MKT."""
    from ib_async import Order

    from app.trading.order_builder import extract_transmitted_price

    lmt_order = Order(orderType="LMT", lmtPrice=123.45)
    assert extract_transmitted_price(lmt_order) == Decimal("123.45")

    stp_order = Order(orderType="STP", auxPrice=99.50)
    assert extract_transmitted_price(stp_order) == Decimal("99.5")

    mkt_order = Order(orderType="MKT")
    assert extract_transmitted_price(mkt_order) is None

    empty_lmt = Order(orderType="LMT", lmtPrice=0.0)
    assert extract_transmitted_price(empty_lmt) is None


def test_build_order_unknown_type_and_none_strategy_and_exit_role() -> None:
    """Verifies build_order behavior for unknown order type, None strategy_name, and EXIT role."""
    unknown_row = OrderRow(
        order_id=99,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_EXIT",
        account_id="A1",
        bracket_role="EXIT",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="TRAIL",
        target_price=Decimal("150.0"),
        tif="DAY",
        strategy_name=None,
        status="Created",
    )
    order = build_order(unknown_row)
    from ib_async.order import UNSET_DOUBLE

    assert order.orderRef == ""
    assert order.ocaGroup == "OCA_TG_EXIT_v4"
    assert order.ocaType == 3
    assert order.lmtPrice == UNSET_DOUBLE
    assert order.auxPrice == UNSET_DOUBLE


@pytest.mark.parametrize(
    ("sec_type", "raw_exchange", "expected"),
    [
        ("STK", None, "SMART"),
        ("STK", "", "SMART"),
        ("STK", "NASDAQ", "SMART"),
        ("STK", "NYSE", "SMART"),
        ("STK", "SMART", "SMART"),
        ("stk", "arca", "SMART"),
        ("FUT", None, "CME"),
        ("FUT", "", "CME"),
        ("FUT", "   ", "CME"),
        ("FUT", "CME", "CME"),
        ("FUT", "NYMEX", "NYMEX"),
        ("FUT", "eurex", "EUREX"),
        ("fut", "cbot", "CBOT"),
        ("UNKNOWN", "GETTEX", "GETTEX"),
        ("UNKNOWN", "", "SMART"),
        ("UNKNOWN", None, "SMART"),
    ],
)
def test_normalize_routing_exchange(
    sec_type: str, raw_exchange: str | None, expected: str
) -> None:
    """Verifies that normalize_routing_exchange maps equities to SMART and preserves/defaults futures."""
    assert normalize_routing_exchange(sec_type, raw_exchange) == expected


def test_build_order_mutant_killers_order_id_tif_and_stk_loc_price() -> None:
    """Tötet Mutanten für orderId, tif-Fallback ('GTC'), parentId, transmit und STK-LOC-Preisrundung."""
    loc_row = OrderRow(
        order_id=777,
        perm_id=None,
        parent_id=555,
        trade_group_id="TG_LOC_STK",
        account_id="DU1",
        bracket_role="TP",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=25,
        order_type="LOC",
        target_price=Decimal("150.126"),
        tif="",
        strategy_name="Momentum",
        status="Created",
    )
    order = build_order(loc_row)
    assert order.orderId == 777
    assert order.orderRef == "Momentum"
    assert order.tif == "GTC"
    assert order.orderType == "LOC"
    assert order.lmtPrice == 150.13
    assert order.ocaGroup == "OCA_TG_LOC_STK_v4"
    assert order.ocaType == 3
