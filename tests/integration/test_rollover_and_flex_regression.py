"""Regressionstests für Future-Rollover-Contract-Pinning und Flex-Query-Reconciliation."""

from __future__ import annotations

import asyncio
import dataclasses
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiosqlite
import pytest

from app.core.config import Config, FlexQueryConfig
from app.core.models import OrderRow
from app.services.flex_query.matcher import (
    ExistingExecutionFingerprint,
    HistoricalTradeContext,
    match_flex_trades,
)
from app.services.flex_query.models import FlexTradeRecord
from app.services.flex_query.parser import parse_flex_xml
from app.services.flex_query.service import FlexReconciliationService
from app.services.importer import run_csv_import
from app.trading.order_builder import symbols_match
from app.trading.worker import (
    WorkerExecutionContext,
    _place_single_child_order,
    get_live_position_quantity,
)


def test_symbols_match_rejects_different_future_expiries() -> None:
    """Konkrete Future-Kontrakte mit unterschiedlichem Verfall dürfen niemals matchen."""
    assert symbols_match("MNQ", "MNQH7", local_symbol_a="MNQZ6") is False
    assert symbols_match("MNQZ6", "MNQH7") is False
    assert symbols_match("MES", "MESH7", local_symbol_a="MESZ6") is False

    # Gleicher Kontrakt oder Root-zu-Kontrakt ohne konkrete Gegenkontrakt-ID bleibt zulässig
    assert symbols_match("MNQ", "MNQZ6", local_symbol_a="MNQZ6") is True
    assert symbols_match("MNQ", "MNQZ6") is True
    assert symbols_match("MNQZ6", "MNQ") is True
    assert symbols_match("MNQZ6", "MNQZ6") is True


def test_get_live_position_quantity_rejects_wrong_future_contract() -> None:
    """Short-Schutz im Worker darf +3 MNQZ6 nicht als Bestand für MNQH7 werten."""
    mock_ib = MagicMock()
    mock_ib.positions.return_value = [
        SimpleNamespace(
            account="U19605236",
            contract=SimpleNamespace(
                symbol="MNQ",
                localSymbol="MNQZ6",
                secType="FUT",
            ),
            position=3.0,
        )
    ]

    assert get_live_position_quantity(mock_ib, "U19605236", "MNQH7") == Decimal("0.0")
    assert get_live_position_quantity(mock_ib, "U19605236", "MNQZ6") == Decimal("3.0")


@pytest.mark.asyncio
async def test_importer_pins_exit_to_existing_filled_future_entry_on_rollover(
    db: aiosqlite.Connection,
    test_config: Config,
    tmp_path: Path,
) -> None:
    """Bei einem Rollover (MNQZ6 -> MNQH7) muss der Exit auf den bestehenden ENTRY (MNQZ6) gepinnt bleiben."""
    # Bestehende Filled ENTRY-Order auf MNQZ6
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id,
            bracket_role, symbol, sec_type, exchange, action, quantity,
            order_type, target_price, tif, strategy_name, status, transmitted_at
        ) VALUES (
            2636, 1353075680, NULL, '1951_TwoPercent_QQQ', 'U19605236',
            'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1,
            'LMT', '647.87', 'DAY', 'TwoPercent', 'Filled', '2026-12-07 06:01:53'
        )
        """
    )
    await db.commit()

    csv_file = tmp_path / "orders_2026_12_10.csv"
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name\n"
        "1951_TwoPercent_QQQ,ENTRY,QQQ,STK,SMART,U19605236,BUY,12,LMT,647.87,DAY,TwoPercent\n"
        "1951_TwoPercent_QQQ,EXIT,QQQ,STK,SMART,U19605236,SELL,12,LMT,659.67,DAY,TwoPercent\n",
        encoding="utf-8",
    )

    futures_cfg = dataclasses.replace(
        test_config.futures,
        enabled_strategies=("*",),
        bafin_cash_protection=False,
    )
    cfg = dataclasses.replace(test_config, futures=futures_cfg)

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["U19605236"]
    mock_ib.positions.return_value = []
    mock_notifier = AsyncMock()
    queue: asyncio.Queue[str] = asyncio.Queue()

    with patch(
        "app.services.importer.resolve_active_future_contract",
        new_callable=AsyncMock,
    ) as mock_resolver:
        mock_resolver.return_value = SimpleNamespace(localSymbol="MNQH7")

        imported = await run_csv_import(
            db=db,
            interactive_brokers=mock_ib,
            csv_path=csv_file,
            queue=queue,
            notifier=mock_notifier,
            config=cfg,
        )

        assert imported == ["1951_TwoPercent_QQQ"]
        mock_resolver.assert_not_awaited()

    async with db.execute(
        "SELECT symbol, sec_type, quantity, status FROM orders "
        "WHERE trade_group_id = '1951_TwoPercent_QQQ' AND bracket_role = 'EXIT'"
    ) as cursor:
        exit_row = await cursor.fetchone()
        assert exit_row is not None
        assert exit_row["symbol"] == "MNQZ6"
        assert exit_row["sec_type"] == "FUT"
        assert exit_row["quantity"] == 1
        assert exit_row["status"] == "Created"


@pytest.mark.asyncio
async def test_worker_blocks_child_order_with_mismatched_future_contract(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Worker blockiert Child-Order fail-closed, wenn ihr Future-Kontrakt vom Parent-ENTRY abweicht."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id,
            bracket_role, symbol, sec_type, exchange, action, quantity,
            order_type, target_price, tif, strategy_name, status
        ) VALUES
            (2636, 1353075680, NULL, '1951_TwoPercent_QQQ', 'U19605236',
             'ENTRY', 'MNQZ6', 'FUT', 'CME', 'BUY', 1, 'LMT', '647.87', 'DAY', 'TwoPercent', 'Filled'),
            (-5, NULL, 2636, '1951_TwoPercent_QQQ', 'U19605236',
             'EXIT', 'MNQH7', 'FUT', 'CME', 'SELL', 1, 'LMT', '659.67', 'DAY', 'TwoPercent', 'Created')
        """
    )
    await db.commit()

    entry_row = OrderRow(
        order_id=2636,
        perm_id=1353075680,
        parent_id=None,
        trade_group_id="1951_TwoPercent_QQQ",
        account_id="U19605236",
        bracket_role="ENTRY",
        symbol="MNQZ6",
        sec_type="FUT",
        exchange="CME",
        action="BUY",
        quantity=1,
        order_type="LMT",
        target_price=Decimal("647.87"),
        tif="DAY",
        strategy_name="TwoPercent",
        status="Filled",
    )
    child_row = OrderRow(
        order_id=-5,
        perm_id=None,
        parent_id=2636,
        trade_group_id="1951_TwoPercent_QQQ",
        account_id="U19605236",
        bracket_role="EXIT",
        symbol="MNQH7",
        sec_type="FUT",
        exchange="CME",
        action="SELL",
        quantity=1,
        order_type="LMT",
        target_price=Decimal("659.67"),
        tif="DAY",
        strategy_name="TwoPercent",
        status="Created",
    )

    mock_ib = MagicMock()
    mock_notifier = AsyncMock()

    success, updated_child = await _place_single_child_order(
        context=WorkerExecutionContext(
            database=db,
            interactive_brokers=mock_ib,
            notifier=mock_notifier,
            config=test_config,
        ),
        child=child_row,
        entry_order=entry_row,
        is_post_fill=True,
        is_last=True,
    )

    assert success is False
    assert updated_child.status == "Error"
    mock_ib.placeOrder.assert_not_called()
    mock_notifier.send_order_failed.assert_awaited_once()

    async with db.execute("SELECT status FROM orders WHERE order_id = -5") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Error"


def test_flex_parser_extracts_ib_exec_id_and_ib_order_id() -> None:
    """Parser extrahiert ibExecutionID und ibOrderID explizit neben tradeID."""
    xml_data = """
    <FlexQueryResponse>
      <FlexStatements>
        <FlexStatement accountId="U19605236" fromDate="20261208" toDate="20261209">
          <Trades>
            <Trade accountId="U19605236" symbol="MESZ6" assetCategory="FUT"
                   dateTime="20261208;155901" buySell="SELL" quantity="-1"
                   tradePrice="7267.75" ibCommission="-1.25" currency="USD"
                   tradeID="987654321" ibExecutionID="0000e0d5.6754abcd.01.01"
                   ibOrderID="677879084" exchange="CME" />
          </Trades>
        </FlexStatement>
      </FlexStatements>
    </FlexQueryResponse>
    """
    parsed = parse_flex_xml(xml_data)
    assert len(parsed.trades) == 1
    trade = parsed.trades[0]
    assert trade.trade_id == "987654321"
    assert trade.ib_exec_id == "0000e0d5.6754abcd.01.01"
    assert trade.ib_order_id == "677879084"


def test_flex_matcher_prevents_misattribution_of_settled_exit_to_old_open_trade() -> (
    None
):
    """Reproduziert 1817_TGIM_SPY vs. 1952_TGIM_SPY in allen 3 Deduplizierungsstufen."""
    old_open = HistoricalTradeContext(
        account_id="U19605236",
        trade_group_id="1817_TGIM_SPY",
        symbol="MESZ6",
        action="BUY",
        quantity=Decimal("1"),
        entry_date="2026-11-16",
        exit_date=None,
        order_ids=(2359, 2391, 2397),
        perm_ids=(1622844200, 2010385286, 56801767),
        parent_order_id=2359,
        sec_type="FUT",
        strategy_name="TGIM",
        is_settled=False,
        status="Filled",
    )
    newer_settled = HistoricalTradeContext(
        account_id="U19605236",
        trade_group_id="1952_TGIM_SPY",
        symbol="MESZ6",
        action="BUY",
        quantity=Decimal("1"),
        entry_date="2026-12-07",
        exit_date="2026-12-08",
        order_ids=(2638, 2654),
        perm_ids=(1353075683, 677879084),
        exec_ids=("0000e0d5.exec.01",),
        parent_order_id=2638,
        sec_type="FUT",
        strategy_name="TGIM",
        is_settled=True,
        status="Filled",
    )

    # Stufe 1: Match über ib_exec_id trotz anderer trade_id
    t_exec = FlexTradeRecord(
        account_id="U19605236",
        symbol="MESZ6",
        date_time="20261208;155901",
        buy_sell="SELL",
        quantity=Decimal("1"),
        price=Decimal("7267.75"),
        total_commission=Decimal("1.25"),
        sec_type="FUT",
        trade_id="9999999",
        ib_exec_id="0000e0d5.exec.01",
    )
    actions_1 = match_flex_trades(
        trades=[t_exec],
        historical_trades=[old_open, newer_settled],
        existing_exec_ids={"0000e0d5.exec.01"},
    )
    assert actions_1[0].action_type == "ALREADY_RECONCILED"

    # Stufe 2: Match über ib_order_id auf bereits abgerechneten Trade (darf NICHT auf old_open umleiten!)
    t_order = FlexTradeRecord(
        account_id="U19605236",
        symbol="MESZ6",
        date_time="20261208;155901",
        buy_sell="SELL",
        quantity=Decimal("1"),
        price=Decimal("7267.75"),
        total_commission=Decimal("1.25"),
        sec_type="FUT",
        trade_id="9999999",
        ib_order_id="677879084",
    )
    actions_2 = match_flex_trades(
        trades=[t_order],
        historical_trades=[old_open, newer_settled],
        existing_exec_ids=set(),
    )
    assert actions_2[0].action_type == "ALREADY_RECONCILED"
    assert actions_2[0].matched_trade_group_id == "1952_TGIM_SPY"

    # Stufe 3: Match über Execution-Fingerprint selbst wenn IBKR weder ibExecutionID noch ibOrderID liefert
    t_no_ids = FlexTradeRecord(
        account_id="U19605236",
        symbol="MESZ6",
        date_time="20261208;155901",
        buy_sell="SELL",
        quantity=Decimal("1"),
        price=Decimal("7267.75"),
        total_commission=Decimal("1.25"),
        sec_type="FUT",
        trade_id="9999999",
    )
    fp = ExistingExecutionFingerprint(
        account_id="U19605236",
        symbol="MESZ6",
        action="SELL",
        executed_date="2026-12-08",
        quantity=Decimal("1"),
        price=Decimal("7267.75"),
    )
    actions_3 = match_flex_trades(
        trades=[t_no_ids],
        historical_trades=[old_open, newer_settled],
        existing_exec_ids=set(),
        existing_exec_fingerprints=[fp],
    )
    assert actions_3[0].action_type == "ALREADY_RECONCILED"


@pytest.mark.asyncio
async def test_flex_service_futures_broker_holding_guard_uses_local_symbol(
    db: aiosqlite.Connection,
) -> None:
    """Broker-Holding-Guard muss bei Futures localSymbol (MESZ6) prüfen und Auto-Exit blockieren."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id,
            bracket_role, symbol, sec_type, exchange, action, quantity,
            order_type, target_price, tif, strategy_name, status, transmitted_at
        ) VALUES (
            2359, 1622844200, NULL, '1817_TGIM_SPY', 'U19605236',
            'ENTRY', 'MESZ6', 'FUT', 'CME', 'BUY', 1,
            'LOC', '754.37', 'DAY', 'TGIM', 'Filled', '2026-11-16 06:30:45'
        )
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('EXEC_2359', 2359, '7431.50', '1', '1.25', 'USD', '2026-11-16 20:59:00')
        """
    )
    await db.commit()

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [
        SimpleNamespace(
            account="U19605236",
            contract=SimpleNamespace(symbol="MES", localSymbol="MESZ6", secType="FUT"),
            position=1.0,
        )
    ]

    service = FlexReconciliationService(
        db=db,
        config=FlexQueryConfig(token="test", query_id="1648911"),
        interactive_brokers_session=mock_ib,
    )
    historical = await service.fetch_historical_trades()

    flex_sell = FlexTradeRecord(
        account_id="U19605236",
        symbol="MESZ6",
        date_time="20261208;155901",
        buy_sell="SELL",
        quantity=Decimal("1"),
        price=Decimal("7267.75"),
        total_commission=Decimal("1.25"),
        sec_type="FUT",
        trade_id="UNMATCHED_SELL",
    )

    reconciled, settled = await service.reconcile_trades((flex_sell,), historical)
    assert reconciled == 0
    assert settled == 0

    async with db.execute(
        "SELECT 1 FROM trades_settlement WHERE trade_group_id = '1817_TGIM_SPY'"
    ) as cursor:
        assert await cursor.fetchone() is None


@pytest.mark.asyncio
async def test_flex_service_does_not_overwrite_cancelled_historical_exit_order(
    db: aiosqlite.Connection,
) -> None:
    """Ein echter MISSING_EXIT darf keine historische Cancelled-EXIT-Order auf Filled überschreiben."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id,
            bracket_role, symbol, sec_type, exchange, action, quantity,
            order_type, target_price, tif, strategy_name, status, transmitted_at
        ) VALUES
            (2359, 1622844200, NULL, '1817_TGIM_SPY', 'U19605236',
             'ENTRY', 'MESZ6', 'FUT', 'CME', 'BUY', 1, 'LOC', '754.37', 'DAY', 'TGIM', 'Filled', '2026-11-16 06:30:45'),
            (2391, 2010385286, 2359, '1817_TGIM_SPY', 'U19605236',
             'EXIT', 'MESZ6', 'FUT', 'CME', 'SELL', 1, 'LOC', '739.95', 'DAY', 'TGIM', 'Cancelled', '2026-11-17 06:31:36')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('EXEC_2359', 2359, '7431.50', '1', '1.25', 'USD', '2026-11-16 20:59:00')
        """
    )
    await db.commit()

    service = FlexReconciliationService(
        db=db,
        config=FlexQueryConfig(token="test", query_id="1648911"),
    )
    historical = await service.fetch_historical_trades()

    flex_sell = FlexTradeRecord(
        account_id="U19605236",
        symbol="MESZ6",
        date_time="20261210;150000",
        buy_sell="SELL",
        quantity=Decimal("1"),
        price=Decimal("7300.00"),
        total_commission=Decimal("1.25"),
        sec_type="FUT",
        trade_id="REAL_EXTERNAL_EXIT",
    )

    reconciled, settled = await service.reconcile_trades(
        (flex_sell,), historical, broker_positions={}
    )
    assert reconciled == 1
    assert settled == 1

    # Historische Order #2391 muss Cancelled bleiben!
    async with db.execute("SELECT status FROM orders WHERE order_id = 2391") as cursor:
        row = await cursor.fetchone()
        assert row is not None
        assert row["status"] == "Cancelled"

    # Synthetische EXIT-Order wurde neu angelegt
    async with db.execute(
        "SELECT order_id, status FROM orders WHERE trade_group_id = '1817_TGIM_SPY' AND order_id < 0"
    ) as cursor:
        synth = await cursor.fetchone()
        assert synth is not None
        assert synth["status"] == "Filled"
