"""Pure Functional Core Mutanten-Killer-Tests für app.trading.settlement.

Deckt die 82 Zeilen reiner Finanzmathematik (_calculate_vwap, _calculate_entry_slippage,
calculate_settlement) ohne Datenbank- oder Async-Abhängigkeiten ab.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from app.trading.settlement import (
    ExecutionTuple,
    SettlementInput,
    _calculate_entry_slippage,
    _calculate_vwap,
    calculate_settlement,
)


@pytest.mark.unit
def test_calculate_vwap_weighted_asymmetric_quantities_and_zero_boundary() -> None:
    """Verifiziert gewichteten VWAP bei ungleichen Teilmengen sowie leere/Null-Mengen."""
    # Leere und Null-Menge -> (0, 0)
    assert _calculate_vwap([]) == (Decimal("0.0"), Decimal("0.0"))
    assert _calculate_vwap(
        [ExecutionTuple(quantity=Decimal("0"), price=Decimal("100"))]
    ) == (Decimal("0.0"), Decimal("0.0"))

    # Asymmetrische Gewichtung: (10*100 + 30*120) / 40 = 4600 / 40 = 115
    total_qty, vwap = _calculate_vwap(
        [
            ExecutionTuple(quantity=Decimal("10"), price=Decimal("100.00")),
            ExecutionTuple(quantity=Decimal("30"), price=Decimal("120.00")),
        ]
    )
    assert total_qty == Decimal("40")
    assert vwap == Decimal("115")


@pytest.mark.unit
@pytest.mark.parametrize(
    (
        "entry_action",
        "entry_price",
        "exit_price",
        "qty",
        "multiplier",
        "commissions",
        "entry_sec_type",
        "entry_target",
        "expected_net_pnl",
        "expected_slippage",
    ),
    [
        # Long Profit mit Vorteil-Slippage (Target 101, Fill 100 -> +1.00)
        (
            "BUY",
            Decimal("100.00"),
            Decimal("110.00"),
            Decimal("10"),
            Decimal("1.0"),
            Decimal("2.50"),
            "STK",
            Decimal("101.00"),
            Decimal("97.50"),
            Decimal("1.00"),
        ),
        # Short Profit mit Nachteil-Slippage (Target 100, Fill 99 -> -1.00)
        (
            "SELL",
            Decimal("99.00"),
            Decimal("90.00"),
            Decimal("10"),
            Decimal("1.0"),
            Decimal("1.50"),
            "STK",
            Decimal("100.00"),
            Decimal("88.50"),
            Decimal("-1.00"),
        ),
        # Future MES Multiplier 5.0 -> Slippage immer 0.0
        (
            "BUY",
            Decimal("5000.00"),
            Decimal("5010.00"),
            Decimal("2"),
            Decimal("5.0"),
            Decimal("3.00"),
            "FUT",
            Decimal("4995.00"),
            Decimal("97.00"),
            Decimal("0.0"),
        ),
        # Future Short MNQ Multiplier 2.0 Loss
        (
            "SELL",
            Decimal("20000.00"),
            Decimal("20050.00"),
            Decimal("1"),
            Decimal("2.0"),
            Decimal("1.20"),
            "FUT",
            Decimal("20000.00"),
            Decimal("-101.20"),
            Decimal("0.0"),
        ),
    ],
)
def test_calculate_settlement_direction_multiplier_slippage_and_commissions(
    entry_action: str,
    entry_price: Decimal,
    exit_price: Decimal,
    qty: Decimal,
    multiplier: Decimal,
    commissions: Decimal,
    entry_sec_type: str,
    entry_target: Decimal,
    expected_net_pnl: Decimal,
    expected_slippage: Decimal,
) -> None:
    """Prüft exakte Vorzeichen-, Multiplikator-, Slippage- und Kommissionsrechnung."""
    inputs = SettlementInput(
        entry_executions=[
            ExecutionTuple(quantity=qty, price=entry_price, target_price=entry_target)
        ],
        exit_executions=[ExecutionTuple(quantity=qty, price=exit_price)],
        entry_target_price=entry_target,
        entry_action=entry_action,
        total_commissions=commissions,
        entry_sec_type=entry_sec_type,
        multiplier=multiplier,
    )
    out = calculate_settlement(inputs)
    assert out.avg_entry_price == entry_price
    assert out.avg_exit_price == exit_price
    assert out.price_diff_slippage == expected_slippage
    assert out.net_profit_loss == expected_net_pnl


@pytest.mark.unit
def test_calculate_entry_slippage_mixed_target_legs_and_fallback() -> None:
    """Prüft gewichtete Leg-Slippage (nur Legs mit target_price > 0) sowie Fallback auf entry_target_price."""
    # Leg 1 mit Target (10 @ 100 vs Target 102 -> +2), Leg 2 ohne Target (MKT) -> gewichtet nur über Leg 1
    mixed = SettlementInput(
        entry_executions=[
            ExecutionTuple(
                quantity=Decimal("10"),
                price=Decimal("100.00"),
                target_price=Decimal("102.00"),
            ),
            ExecutionTuple(
                quantity=Decimal("20"),
                price=Decimal("105.00"),
                target_price=None,
            ),
        ],
        exit_executions=[ExecutionTuple(quantity=Decimal("30"), price=Decimal("110"))],
        entry_target_price=Decimal("102.00"),
        entry_action="BUY",
        total_commissions=Decimal("0"),
    )
    assert _calculate_entry_slippage(mixed, Decimal("103.33"), Decimal("1")) == Decimal(
        "2.00"
    )

    # Fallback wenn kein Leg ein target_price hat, aber entry_target_price > 0
    fallback = SettlementInput(
        entry_executions=[
            ExecutionTuple(quantity=Decimal("10"), price=Decimal("99.00"))
        ],
        exit_executions=[ExecutionTuple(quantity=Decimal("10"), price=Decimal("105"))],
        entry_target_price=Decimal("100.00"),
        entry_action="BUY",
        total_commissions=Decimal("0"),
    )
    assert _calculate_entry_slippage(
        fallback, Decimal("99.00"), Decimal("1")
    ) == Decimal("1.00")
