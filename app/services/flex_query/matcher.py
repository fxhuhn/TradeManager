"""
Zuordnungs- und Allokations-Engine für Flex Query Datensätze (Functional Core).

Matcht geparste Flex-Statement-Einträge deterministisch gegen lokale Trade-Kontexte
(nach Symbol, Ausführungs-IDs und Haltedauer) oder allokiert sie auf Account-Ebene.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal

from app.core.models import CashLedgerRow
from app.services.flex_query.models import (
    FlexBorrowFeeRecord,
    FlexCashTransactionRecord,
    FlexDividendAccrualRecord,
    FlexTradeFeeRecord,
    FlexTradeRecord,
    ParsedFlexStatement,
)
from app.services.flex_query.parser import (
    generate_external_reference_id,
    parse_ibkr_date,
)
from app.trading.order_builder import normalize_symbol, symbols_match


@dataclass(frozen=True)
class HistoricalTradeContext:
    """Kapselt den historischen Kontext einer lokalen Trade-Gruppe für das Matching."""

    account_id: str
    trade_group_id: str
    symbol: str
    action: str  # BUY (Long) oder SELL (Short)
    quantity: Decimal = Decimal("0.0")
    entry_date: str = ""  # YYYY-MM-DD
    exit_date: str | None = None  # YYYY-MM-DD (None wenn noch offen)
    order_ids: tuple[int, ...] = ()
    perm_ids: tuple[int, ...] = ()
    exec_ids: tuple[str, ...] = ()
    parent_order_id: int | None = None
    sec_type: str = "STK"
    strategy_name: str | None = None
    is_settled: bool = False
    status: str = "Filled"


@dataclass(frozen=True)
class ExistingExecutionFingerprint:
    """Eindeutiger Ausführungs-Fingerabdruck zur ID-unabhängigen Deduplizierung."""

    account_id: str
    symbol: str
    action: str
    executed_date: str
    quantity: Decimal
    price: Decimal


@dataclass(frozen=True)
class FlexTradeReconciliationAction:
    """Ergebnis des Abgleichs eines FlexTradeRecords gegen historische Trade-Kontexte."""

    trade: FlexTradeRecord
    action_type: str  # "ALREADY_RECONCILED", "MISSING_EXIT", "MISSING_ENTRY", "UNMATCHED", "BROKER_HOLDING_ACTIVE"
    matched_trade_group_id: str | None = None
    matched_parent_order_id: int | None = None
    symbol: str = ""
    strategy_name: str | None = None
    sec_type: str = "STK"


def _extract_numeric_order_ids(trade: FlexTradeRecord) -> tuple[int, ...]:
    """Extrahiert numerische IBKR-Order-/Perm-IDs aus einem FlexTradeRecord."""
    candidate_ids: list[int] = []
    for raw_ref in (trade.ib_order_id, trade.order_reference):
        if raw_ref and raw_ref.strip().lstrip("-").isdigit():
            parsed = int(raw_ref.strip())
            if parsed not in candidate_ids:
                candidate_ids.append(parsed)
    return tuple(candidate_ids)


def _find_owner_context_by_order_id(
    trade: FlexTradeRecord,
    historical_trades: Sequence[HistoricalTradeContext],
) -> HistoricalTradeContext | None:
    """Sucht den exakten Eigentümer-Kontext über ibOrderID/perm_id/order_id."""
    candidate_ids = _extract_numeric_order_ids(trade)
    if not candidate_ids:
        return None
    for context in historical_trades:
        if context.account_id != trade.account_id:
            continue
        if any(
            cid in context.perm_ids or cid in context.order_ids for cid in candidate_ids
        ):
            return context
    return None


def _matches_existing_fingerprint(
    trade: FlexTradeRecord,
    target_date: str,
    existing_exec_fingerprints: Sequence[ExistingExecutionFingerprint],
    used_fp_indices: set[int],
) -> bool:
    """Prüft, ob ein identischer Fill bereits lokal verbucht ist (Fallback ohne Flex-IDs)."""
    trade_action = trade.buy_sell.strip().upper()
    trade_qty = Decimal(str(trade.quantity))
    trade_price = Decimal(str(trade.price))
    for idx, fp in enumerate(existing_exec_fingerprints):
        if idx in used_fp_indices:
            continue
        if fp.account_id != trade.account_id:
            continue
        if fp.action.strip().upper() != trade_action:
            continue
        if fp.executed_date != target_date:
            continue
        if not symbols_match(trade.symbol, fp.symbol):
            continue
        if abs(trade_qty - fp.quantity) > Decimal("0.0001"):
            continue
        if abs(trade_price - fp.price) > Decimal("0.01"):
            continue
        used_fp_indices.add(idx)
        return True
    return False


def match_flex_trades(
    trades: Sequence[FlexTradeRecord],
    historical_trades: Sequence[HistoricalTradeContext],
    existing_exec_ids: set[str],
    broker_positions: Mapping[str, Decimal] | None = None,
    existing_exec_fingerprints: Sequence[ExistingExecutionFingerprint] = (),
) -> list[FlexTradeReconciliationAction]:
    """Gleicht FlexTradeRecords gegen lokale historische Trade-Kontexte ab (Functional Core).

    Ermittelt in 4 deterministischen Stufen für jeden Trade, ob er bereits lokal verbucht ist
    oder eine fehlende Ausführung (z. B. Zwangsliquidierung oder manueller Exit) darstellt:
    1. Exakte Execution-ID-Deduplizierung (ib_exec_id / trade_id)
    2. Exakte Order-/PermID-Zuordnung (auch auf bereits abgerechnete Trades)
    3. Execution-Fingerprint-Deduplizierung (Fallback bei fehlenden Flex-IDs)
    4. Kontrattscharfe Heuristik + Broker-Holding-Guard + 1:1-Konsum-Invariante
    """
    actions: list[FlexTradeReconciliationAction] = []
    consumed_trade_groups: set[str] = set()
    used_fp_indices: set[int] = set()

    for trade in trades:
        # Stufe 1: Exakte Execution-ID-Deduplizierung (ibExecutionID oder tradeID)
        if (trade.ib_exec_id and trade.ib_exec_id in existing_exec_ids) or (
            trade.trade_id and trade.trade_id in existing_exec_ids
        ):
            actions.append(
                FlexTradeReconciliationAction(
                    trade=trade,
                    action_type="ALREADY_RECONCILED",
                    symbol=trade.symbol,
                )
            )
            continue

        target_date = parse_ibkr_date(trade.date_time)

        # Stufe 2: Exakte Order-/PermID-Zuordnung (vor jeder Heuristik)
        matched_context = _find_owner_context_by_order_id(trade, historical_trades)
        matched_by_order_id = matched_context is not None
        if matched_context is not None and matched_context.is_settled:
            actions.append(
                FlexTradeReconciliationAction(
                    trade=trade,
                    action_type="ALREADY_RECONCILED",
                    matched_trade_group_id=matched_context.trade_group_id,
                    matched_parent_order_id=matched_context.parent_order_id,
                    symbol=matched_context.symbol,
                    strategy_name=matched_context.strategy_name,
                    sec_type=matched_context.sec_type,
                )
            )
            continue

        # Stufe 3: Execution-Fingerprint-Deduplizierung (Fallback bei fehlenden Flex-IDs)
        if matched_context is None and _matches_existing_fingerprint(
            trade, target_date, existing_exec_fingerprints, used_fp_indices
        ):
            actions.append(
                FlexTradeReconciliationAction(
                    trade=trade,
                    action_type="ALREADY_RECONCILED",
                    symbol=trade.symbol,
                )
            )
            continue

        # Stufe 4: Fallback-Heuristik nach Account, Symbol, Menge und Datum
        if matched_context is None:
            for context in historical_trades:
                if context.account_id != trade.account_id:
                    continue
                if not symbols_match(trade.symbol, context.symbol):
                    continue
                # Invariante 2: Mengenkonsistenz
                if abs(Decimal(str(trade.quantity)) - context.quantity) > Decimal(
                    "0.0001"
                ):
                    continue
                if target_date >= context.entry_date:
                    # Bevorzuge offene (nicht abgewickelte, noch nicht konsumierte) Trades
                    if (
                        not context.is_settled
                        and context.trade_group_id not in consumed_trade_groups
                    ):
                        matched_context = context
                        break
                    elif matched_context is None:
                        matched_context = context

        if matched_context is None:
            actions.append(
                FlexTradeReconciliationAction(
                    trade=trade,
                    action_type="UNMATCHED",
                    symbol=trade.symbol,
                )
            )
            continue

        # Auswertung: Schließung (EXIT) oder Einstieg (ENTRY)
        if trade.buy_sell.upper() != matched_context.action.upper():
            if matched_context.is_settled:
                actions.append(
                    FlexTradeReconciliationAction(
                        trade=trade,
                        action_type="ALREADY_RECONCILED",
                        matched_trade_group_id=matched_context.trade_group_id,
                        matched_parent_order_id=matched_context.parent_order_id,
                        symbol=matched_context.symbol,
                        strategy_name=matched_context.strategy_name,
                        sec_type=matched_context.sec_type,
                    )
                )
            elif matched_context.status in ("Cancelled", "Error"):
                actions.append(
                    FlexTradeReconciliationAction(
                        trade=trade,
                        action_type="UNMATCHED",
                        symbol=trade.symbol,
                    )
                )
            else:
                # Invariante 1: Broker-Holding Guard nur für heuristische Matches (Stufe 4)
                # und richtungsbezogen (Same-Day-Re-Entry via Stufe 2 oder offene Gegenrichtung blockieren nicht).
                norm_sym = normalize_symbol(trade.symbol)
                broker_qty = (
                    broker_positions.get(norm_sym, Decimal("0.0"))
                    if broker_positions is not None
                    else Decimal("0.0")
                )
                has_same_direction_holding = (
                    (broker_qty > Decimal("0.0"))
                    if matched_context.action.upper() == "BUY"
                    else (broker_qty < Decimal("0.0"))
                )
                if (
                    not matched_by_order_id
                    and broker_positions is not None
                    and has_same_direction_holding
                ):
                    actions.append(
                        FlexTradeReconciliationAction(
                            trade=trade,
                            action_type="BROKER_HOLDING_ACTIVE",
                            matched_trade_group_id=matched_context.trade_group_id,
                            matched_parent_order_id=matched_context.parent_order_id,
                            symbol=matched_context.symbol,
                            strategy_name=matched_context.strategy_name,
                            sec_type=matched_context.sec_type,
                        )
                    )
                else:
                    consumed_trade_groups.add(matched_context.trade_group_id)
                    actions.append(
                        FlexTradeReconciliationAction(
                            trade=trade,
                            action_type="MISSING_EXIT",
                            matched_trade_group_id=matched_context.trade_group_id,
                            matched_parent_order_id=matched_context.parent_order_id,
                            symbol=matched_context.symbol,
                            strategy_name=matched_context.strategy_name,
                            sec_type=matched_context.sec_type,
                        )
                    )
        else:
            actions.append(
                FlexTradeReconciliationAction(
                    trade=trade,
                    action_type="MISSING_ENTRY",
                    matched_trade_group_id=matched_context.trade_group_id,
                    matched_parent_order_id=matched_context.parent_order_id,
                    symbol=matched_context.symbol,
                    strategy_name=matched_context.strategy_name,
                    sec_type=matched_context.sec_type,
                )
            )

    return actions


def _find_matching_trade(
    symbol: str,
    target_date: str,
    action: str,
    trades: Sequence[HistoricalTradeContext],
) -> HistoricalTradeContext | None:
    """Findet eine Trade-Gruppe, die das gegebene Symbol am target_date im angegebenen Modus hielt."""
    clean_symbol = symbol.strip().upper()
    for trade in trades:
        if trade.symbol.strip().upper() != clean_symbol:
            continue
        if trade.action.strip().upper() != action.strip().upper():
            continue
        # Zeitfenster prüfen: entry_date <= target_date <= exit_date
        if trade.entry_date <= target_date:
            if trade.exit_date is None or target_date <= trade.exit_date:
                return trade
    return None


def _is_capital_transfer(tx_type: str, desc_lower: str) -> bool:
    """Ermittelt, ob es sich um eine reine Eigenkapital-Einlage oder -Entnahme handelt.

    Externe Einzahlungen und Auszahlungen (z. B. Electronic Fund Transfers, Deposits,
    Withdrawals) sind keine Handelskosten oder Betriebsausgaben und dürfen nicht im
    cash_ledger verbucht werden.
    """
    transfer_keywords = (
        "deposit",
        "withdrawal",
        "electronic fund transfer",
        "cash receipts",
        "fund transfer",
        "capital transfer",
        "transfers",
    )
    return any(keyword in tx_type for keyword in transfer_keywords) or any(
        keyword in desc_lower for keyword in transfer_keywords
    )


def match_flex_statement(
    statement: ParsedFlexStatement,
    historical_trades: Sequence[HistoricalTradeContext],
) -> list[CashLedgerRow]:
    """Wandelt ein ParsedFlexStatement in normalisierte CashLedgerRow-Einträge um.

    Args:
        statement: Das geparste Flex Query Statement.
        historical_trades: Liste aller bekannten historischen und aktiven Trade-Kontexte.

    Returns:
        list[CashLedgerRow]: Liste normalisierter Buchungssätze für cash_ledger.
    """
    return [
        *_match_borrow_fees(statement.borrow_fees, historical_trades),
        *_match_dividend_accruals(statement.dividend_accruals, historical_trades),
        *_match_cash_transactions(statement.cash_transactions, historical_trades),
        *_match_trade_fees(statement.trade_fees, historical_trades),
    ]


def _match_borrow_fees(
    borrow_fees: Sequence[FlexBorrowFeeRecord],
    historical_trades: Sequence[HistoricalTradeContext],
) -> list[CashLedgerRow]:
    """Ordnet Hard-to-Borrow-Gebühren passenden Short-Trades zu."""
    ledger_rows: list[CashLedgerRow] = []
    for borrow_fee_record in borrow_fees:
        matched_trade = _find_matching_trade(
            symbol=borrow_fee_record.symbol,
            target_date=borrow_fee_record.value_date,
            action="SELL",
            trades=historical_trades,
        )
        trade_group_id = matched_trade.trade_group_id if matched_trade else None
        reference_id = generate_external_reference_id(
            borrow_fee_record.account_id,
            borrow_fee_record.value_date,
            borrow_fee_record.symbol,
            "BORROW_FEE",
            borrow_fee_record.borrow_fee,
        )
        ledger_rows.append(
            CashLedgerRow(
                account_id=borrow_fee_record.account_id,
                trade_group_id=trade_group_id,
                symbol=borrow_fee_record.symbol,
                category="BORROW_FEE",
                description=(
                    borrow_fee_record.description
                    or f"Hard-to-Borrow fee for {borrow_fee_record.symbol}"
                ),
                amount=borrow_fee_record.borrow_fee,
                currency=borrow_fee_record.currency,
                fx_rate_to_base=borrow_fee_record.fx_rate_to_base,
                amount_in_base=(
                    borrow_fee_record.borrow_fee * borrow_fee_record.fx_rate_to_base
                ),
                status="SETTLED",
                effective_date=borrow_fee_record.value_date,
                settled_date=borrow_fee_record.value_date,
                source="FLEX_QUERY",
                external_reference_id=reference_id,
            )
        )
    return ledger_rows


def _match_dividend_accruals(
    dividend_accruals: Sequence[FlexDividendAccrualRecord],
    historical_trades: Sequence[HistoricalTradeContext],
) -> list[CashLedgerRow]:
    """Ordnet offene Dividendenabgrenzungen (inkl. Quellensteuer) Long-Trades zu."""
    ledger_rows: list[CashLedgerRow] = []
    for accrual in dividend_accruals:
        matched_trade = _find_matching_trade(
            symbol=accrual.symbol,
            target_date=accrual.ex_date,
            action="BUY",
            trades=historical_trades,
        )
        trade_group_id = matched_trade.trade_group_id if matched_trade else None

        reference_gross = generate_external_reference_id(
            accrual.account_id,
            accrual.ex_date,
            accrual.symbol,
            "DIVIDEND_ACCRUAL_GROSS",
            accrual.gross_amount,
        )
        ledger_rows.append(
            CashLedgerRow(
                account_id=accrual.account_id,
                trade_group_id=trade_group_id,
                symbol=accrual.symbol,
                category="DIVIDEND",
                description=(
                    f"Accrued gross dividend for {accrual.symbol} (Ex: {accrual.ex_date})"
                ),
                amount=accrual.gross_amount,
                currency=accrual.currency,
                fx_rate_to_base=accrual.fx_rate_to_base,
                amount_in_base=accrual.gross_amount * accrual.fx_rate_to_base,
                status="PENDING",
                effective_date=accrual.ex_date,
                settled_date=accrual.pay_date,
                source="FLEX_QUERY",
                external_reference_id=reference_gross,
            )
        )

        if accrual.tax > Decimal("0.0"):
            reference_tax = generate_external_reference_id(
                accrual.account_id,
                accrual.ex_date,
                accrual.symbol,
                "DIVIDEND_ACCRUAL_TAX",
                accrual.tax,
            )
            tax_amount = -accrual.tax
            ledger_rows.append(
                CashLedgerRow(
                    account_id=accrual.account_id,
                    trade_group_id=trade_group_id,
                    symbol=accrual.symbol,
                    category="WITHHOLDING_TAX",
                    description=f"Accrued dividend withholding tax for {accrual.symbol}",
                    amount=tax_amount,
                    currency=accrual.currency,
                    fx_rate_to_base=accrual.fx_rate_to_base,
                    amount_in_base=tax_amount * accrual.fx_rate_to_base,
                    status="PENDING",
                    effective_date=accrual.ex_date,
                    settled_date=accrual.pay_date,
                    source="FLEX_QUERY",
                    external_reference_id=reference_tax,
                )
            )
    return ledger_rows


def _classify_cash_transaction(
    transaction_type: str,
    description_lower: str,
) -> tuple[str | None, str | None]:
    """Klassifiziert eine Cash-Transaktion in (Ledger-Kategorie, Trade-Matching-Action)."""
    if "payment in lieu" in transaction_type or "payment in lieu" in description_lower:
        return "PAYMENT_IN_LIEU", "SELL"
    if "dividend" in transaction_type:
        return "DIVIDEND", "BUY"
    if "withholding tax" in transaction_type:
        return "WITHHOLDING_TAX", "BUY"
    if "broker interest paid" in transaction_type:
        return "INTEREST_DEBIT", None
    if "broker interest received" in transaction_type:
        if "syep" in description_lower or "managed securities" in description_lower:
            return "SYEP_INCOME", None
        return "INTEREST_CREDIT", None
    if "other fees" in transaction_type or "fee" in transaction_type:
        if any(
            keyword in description_lower for keyword in ("cme", "globex", "market data")
        ):
            return "MARKET_DATA", None
        return "OTHER_FEE", None
    return None, None


def _match_cash_transactions(
    cash_transactions: Sequence[FlexCashTransactionRecord],
    historical_trades: Sequence[HistoricalTradeContext],
) -> list[CashLedgerRow]:
    """Ordnet Cash-Transaktionen (Dividenden, Steuern, Zinsen, Gebühren) zu."""
    ledger_rows: list[CashLedgerRow] = []
    for transaction_record in cash_transactions:
        clean_date = parse_ibkr_date(transaction_record.date_time)
        transaction_type = transaction_record.transaction_type.strip().lower()
        description_lower = transaction_record.description.lower()
        symbol = transaction_record.symbol if transaction_record.symbol else None

        if _is_capital_transfer(transaction_type, description_lower):
            continue

        category, match_action = _classify_cash_transaction(
            transaction_type, description_lower
        )
        if category is None:
            continue

        trade_group_id: str | None = None
        if symbol and match_action is not None:
            matched_trade = _find_matching_trade(
                symbol, clean_date, match_action, historical_trades
            )
            trade_group_id = matched_trade.trade_group_id if matched_trade else None

        reference_id = generate_external_reference_id(
            transaction_record.account_id,
            transaction_record.date_time,
            transaction_record.transaction_type,
            transaction_record.symbol,
            transaction_record.amount,
            transaction_record.currency,
            transaction_record.fx_rate_to_base,
            transaction_record.description,
        )
        ledger_rows.append(
            CashLedgerRow(
                account_id=transaction_record.account_id,
                trade_group_id=trade_group_id,
                symbol=symbol,
                category=category,
                description=transaction_record.description,
                amount=transaction_record.amount,
                currency=transaction_record.currency,
                fx_rate_to_base=transaction_record.fx_rate_to_base,
                amount_in_base=(
                    transaction_record.amount * transaction_record.fx_rate_to_base
                ),
                status="SETTLED",
                effective_date=clean_date,
                settled_date=clean_date,
                source="FLEX_QUERY",
                external_reference_id=reference_id,
            )
        )
    return ledger_rows


def _resolve_trade_fee_group(
    fee_record: FlexTradeFeeRecord,
    clean_date: str,
    historical_trades: Sequence[HistoricalTradeContext],
) -> str | None:
    """Ermittelt die zugehörige Trade-Gruppe einer Trade-Fee per ID oder Symbol/Datum-Fallback."""
    for trade in historical_trades:
        if fee_record.trade_id and fee_record.trade_id in trade.exec_ids:
            return trade.trade_group_id
        if (
            fee_record.order_reference
            and fee_record.order_reference.lstrip("-").isdigit()
        ):
            reference_order_id = int(fee_record.order_reference)
            if (
                reference_order_id in trade.order_ids
                or reference_order_id in trade.perm_ids
            ):
                return trade.trade_group_id

    if not fee_record.symbol:
        return None
    matched_trade = _find_matching_trade(
        symbol=fee_record.symbol,
        target_date=clean_date,
        action=fee_record.buy_sell,
        trades=historical_trades,
    )
    return matched_trade.trade_group_id if matched_trade else None


def _match_trade_fees(
    trade_fees: Sequence[FlexTradeFeeRecord],
    historical_trades: Sequence[HistoricalTradeContext],
) -> list[CashLedgerRow]:
    """Ordnet regulatorische und Börsengebühren aus Commission-Details zu."""
    ledger_rows: list[CashLedgerRow] = []
    for fee_record in trade_fees:
        clean_date = parse_ibkr_date(fee_record.date_time)
        matched_trade_group = _resolve_trade_fee_group(
            fee_record, clean_date, historical_trades
        )

        fee_components = (
            (
                fee_record.third_party_regulatory_charge,
                "REGULATORY_FEE",
                f"Regulatory fee for {fee_record.symbol}",
            ),
            (
                fee_record.third_party_execution_charge,
                "EXCHANGE_FEE",
                f"Exchange fee for {fee_record.symbol}",
            ),
        )
        for charge, category, description in fee_components:
            if charge == Decimal("0.0"):
                continue
            reference_id = generate_external_reference_id(
                fee_record.account_id,
                fee_record.date_time,
                fee_record.symbol,
                category,
                charge,
            )
            fee_amount = -abs(charge)
            ledger_rows.append(
                CashLedgerRow(
                    account_id=fee_record.account_id,
                    trade_group_id=matched_trade_group,
                    symbol=fee_record.symbol,
                    category=category,
                    description=description,
                    amount=fee_amount,
                    currency=fee_record.currency,
                    fx_rate_to_base=fee_record.fx_rate_to_base,
                    amount_in_base=fee_amount * fee_record.fx_rate_to_base,
                    status="SETTLED",
                    effective_date=clean_date,
                    settled_date=clean_date,
                    source="FLEX_QUERY",
                    external_reference_id=reference_id,
                )
            )
    return ledger_rows
