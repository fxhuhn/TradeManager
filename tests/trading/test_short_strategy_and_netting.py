"""Umfassende Test-Suite für Phase 2: Short-Strategien (Ikarus Fade), Error 201, Same-Day-Re-Entry & Long+Short-Netting."""

from __future__ import annotations

import asyncio
import dataclasses
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import aiosqlite
import pytest

from app.core.config import Config
from app.core.models import OrderRow
from app.services.csv_reader import load_csv, validate_group
from app.services.flex_query.matcher import (
    HistoricalTradeContext,
    match_flex_trades,
)
from app.services.flex_query.models import FlexTradeRecord
from app.services.importer import _process_daily_csv_file, run_csv_import
from app.trading.callbacks import TwsCallbacksManager
from app.trading.error_codes import (
    consume_short_locate_rejections,
    is_reauthorization_error,
    is_short_locate_error,
    register_short_locate_rejection,
)
from app.trading.recovery import (
    _try_recover_indirect_entry_fill,
    reconcile_broker_positions,
)
from app.trading.settlement import settle_trade_group
from app.trading.worker import (
    _adjust_exit_order_quantity,
    _calculate_netting_exit_quantity,
    _verify_margin_and_cushion,
)

# ---------------------------------------------------------------------------
# 1. Error 201 & Short-Locate vs. Reauthorization
# ---------------------------------------------------------------------------


def test_short_locate_error_does_not_trigger_reauth() -> None:
    """IBKR Error 201 wegen fehlender Short-Verfügbarkeit darf niemals Reauth auslösen."""
    msg = "Order rejected - reason: This security is not available for short sale."
    assert is_short_locate_error(201, msg) is True
    assert is_reauthorization_error(201, msg) is False

    htb_msg = "Order rejected - reason: No shares available to short (hard to borrow)."
    assert is_short_locate_error(201, htb_msg) is True
    assert is_reauthorization_error(201, htb_msg) is False


def test_real_reauthorization_error_still_detected() -> None:
    """Echte Client-Portal-Token-/Security-Device-Meldungen werden weiterhin erkannt."""
    reauth_msg = "Please login to Client Portal and verify using your security device."
    assert is_short_locate_error(201, reauth_msg) is False
    assert is_reauthorization_error(201, reauth_msg) is True


@pytest.mark.asyncio
async def test_whatif_short_locate_aborts_immediately_without_timeout(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Error 201 Short-Locate im What-If bricht sofort ab, setzt Error und registriert Short-Reject."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, trade_group_id, account_id, bracket_role, symbol, sec_type,
            exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (-11, '205_IkarusFade_HTB', 'DU123', 'ENTRY', 'HTB', 'STK', 'SMART',
                  'SELL', 20, 'LMT', '50.00', 'DAY', 'IkarusFade', 'Created')
        """
    )
    await db.commit()

    entry_order = OrderRow(
        order_id=-11,
        perm_id=None,
        parent_id=None,
        trade_group_id="205_IkarusFade_HTB",
        account_id="DU123",
        bracket_role="ENTRY",
        symbol="HTB",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=20,
        order_type="LMT",
        target_price=Decimal("50.00"),
        tif="DAY",
        strategy_name="IkarusFade",
        status="Created",
    )

    listeners: list[object] = []

    class FakeErrorEvent:
        def connect(self, fn: object) -> None:
            listeners.append(fn)

        def disconnect(self, fn: object) -> None:
            if fn in listeners:
                listeners.remove(fn)

    async def slow_whatif(*_args: object, **_kwargs: object) -> None:
        await asyncio.sleep(0.02)
        for fn in list(listeners):
            fn(1, 201, "This security is not available for short sale", None)  # type: ignore[operator]
        await asyncio.sleep(10.0)

    mock_ib = MagicMock()
    mock_ib.accountValues.return_value = []
    mock_ib.errorEvent = FakeErrorEvent()
    mock_ib.whatIfOrderAsync = slow_whatif

    notifier = MagicMock()
    notifier.send_order_failed = AsyncMock(return_value=True)

    passed, updated_order = await _verify_margin_and_cushion(
        db, mock_ib, entry_order, test_config, notifier
    )

    assert passed is False
    assert updated_order.status == "Error"
    notifier.send_order_failed.assert_awaited_once()
    assert -11 in consume_short_locate_rejections([-11])


@pytest.mark.asyncio
async def test_callbacks_fail_order_in_db_registers_short_locate_and_deduplicates_alert(
    db: aiosqlite.Connection,
    test_config: Config,
) -> None:
    """Asynchroner Error 201 registriert Short-Locate und sendet keinen Doppel-Alert."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, trade_group_id, account_id, bracket_role, symbol, sec_type,
            exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (701, '205_IkarusFade_HTB2', 'DU123', 'ENTRY', 'HTB2', 'STK', 'SMART',
                  'SELL', 10, 'LMT', '100.00', 'DAY', 'IkarusFade', 'Submitted')
        """
    )
    await db.commit()

    async def db_factory() -> aiosqlite.Connection:
        conn = await aiosqlite.connect("file::memory:?cache=shared", uri=True)
        conn.row_factory = aiosqlite.Row
        return conn

    notifier = MagicMock()
    notifier.send_order_failed = AsyncMock(return_value=True)

    manager = TwsCallbacksManager(
        db_factory=db_factory,
        interactive_brokers=MagicMock(),
        notifier=notifier,
        config=test_config,
        trigger_settlement_callback=AsyncMock(),
        handle_retriable_error_callback=AsyncMock(),
        run_recovery_callback=AsyncMock(),
        run_reconnect_callback=AsyncMock(),
    )

    await manager._fail_order_in_db(
        701, 201, "Order rejected - reason: No shares available to short"
    )
    # Zweiter Aufruf für dieselbe Order (z. B. Race mit Worker) darf keinen zweiten Alert senden
    await manager._fail_order_in_db(
        701, 201, "Order rejected - reason: No shares available to short"
    )

    assert notifier.send_order_failed.await_count == 1
    assert 701 in consume_short_locate_rejections([701])


@pytest.mark.asyncio
async def test_daily_csv_with_short_locate_error_archives_as_bak(
    db: aiosqlite.Connection,
    test_config: Config,
    tmp_path: Path,
) -> None:
    """Eine Short-Locate-Ablehnung (Error 201) verschiebt die Tages-CSV nach .bak statt .err."""
    csv_file = tmp_path / "orders_2026_12_20.csv"
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
        "205_IkarusFade_TER,ENTRY,TER,STK,SMART,DU123,SELL,10,LMT,120.50,DAY,IkarusFade,\n",
        encoding="utf-8-sig",
    )

    async def db_factory() -> aiosqlite.Connection:
        conn = await aiosqlite.connect("file::memory:?cache=shared", uri=True)
        conn.row_factory = aiosqlite.Row
        return conn

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["DU123"]
    mock_ib.isConnected.return_value = True
    mock_ib.positions.return_value = []
    mock_ib.accountValues.return_value = [
        MagicMock(account="DU123", tag="NetLiquidation", value="100000"),
        MagicMock(account="DU123", tag="AvailableFunds", value="50000"),
        MagicMock(account="DU123", tag="TotalCashValue", value="50000"),
    ]

    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)
    queue: asyncio.Queue[str] = asyncio.Queue()

    async def fake_worker() -> None:
        group_id = await queue.get()
        async with db.execute(
            "SELECT order_id FROM orders WHERE trade_group_id = ?", (group_id,)
        ) as cursor:
            row = await cursor.fetchone()
        assert row is not None
        order_id = int(row["order_id"])
        await db.execute(
            "UPDATE orders SET status = 'Error' WHERE order_id = ?", (order_id,)
        )
        await db.commit()
        register_short_locate_rejection(order_id)
        queue.task_done()

    worker_task = asyncio.create_task(fake_worker())
    await _process_daily_csv_file(
        db_factory=db_factory,
        interactive_brokers=mock_ib,
        csv_file=csv_file,
        queue=queue,
        notifier=notifier,
        config=test_config,
    )
    await worker_task

    archive_dir = tmp_path / "archive"
    assert (archive_dir / "orders_2026_12_20.csv.bak").exists()
    assert not (archive_dir / "orders_2026_12_20.csv.err").exists()


# ---------------------------------------------------------------------------
# 2. CSV 13 Spalten (currency), Same-Day-Re-Entry & BatchCashBudget Margin-Math
# ---------------------------------------------------------------------------


def test_load_csv_supports_13_columns_with_optional_currency(tmp_path: Path) -> None:
    """Akzeptiert optionale 13. Spalte currency (leer oder ISO-Code) und lehnt ungültige Werte ab."""
    csv_file = tmp_path / "orders_2026_12_20.csv"
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
        "205_IkarusFade_TER,ENTRY,TER,STK,SMART,DU123,SELL,10,LMT,120.50,DAY,IkarusFade,\n"
        "206_IkarusFade_SAP,ENTRY,SAP.DE,STK,SMART,DU123,SELL,5,LMT,210.00,DAY,IkarusFade,EUR\n"
        "207_BadCurr,ENTRY,AAPL,STK,SMART,DU123,SELL,5,LMT,200.00,DAY,IkarusFade,EURO\n",
        encoding="utf-8-sig",
    )

    groups = load_csv(csv_file)
    assert groups["205_IkarusFade_TER"][0].currency == ""
    assert validate_group("205_IkarusFade_TER", groups["205_IkarusFade_TER"]) == (
        True,
        "",
    )
    assert groups["206_IkarusFade_SAP"][0].currency == "EUR"
    assert validate_group("206_IkarusFade_SAP", groups["206_IkarusFade_SAP"]) == (
        True,
        "",
    )
    is_valid, err = validate_group("207_BadCurr", groups["207_BadCurr"])
    assert is_valid is False
    assert "currency" in err


@pytest.mark.asyncio
async def test_same_day_reentry_enqueues_exit_before_entry(
    db: aiosqlite.Connection,
    test_config: Config,
    tmp_path: Path,
) -> None:
    """Same-Day-Re-Entry: EXIT BUY MKT OPG wird deterministisch vor ENTRY SELL LMT DAY eingereiht."""
    # Vorhandener offener Short-Entry für 101_IkarusFade_TER in DB
    await db.execute(
        """
        INSERT INTO orders (
            order_id, trade_group_id, account_id, bracket_role, symbol, sec_type,
            exchange, action, quantity, order_type, target_price, tif, strategy_name, status
        ) VALUES (501, '101_IkarusFade_TER', 'DU123', 'ENTRY', 'TER', 'STK', 'SMART',
                  'SELL', 10, 'LMT', '115.00', 'DAY', 'IkarusFade', 'Filled')
        """
    )
    await db.commit()

    # CSV listet bewusst ENTRY zuerst, EXIT danach
    csv_file = tmp_path / "orders_2026_12_20.csv"
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
        "205_IkarusFade_TER,ENTRY,TER,STK,SMART,DU123,SELL,10,LMT,125.00,DAY,IkarusFade,\n"
        "101_IkarusFade_TER,EXIT,TER,STK,SMART,DU123,BUY,10,MKT,,OPG,IkarusFade,\n",
        encoding="utf-8-sig",
    )

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["DU123"]
    mock_ib.isConnected.return_value = True
    mock_ib.positions.return_value = []
    mock_ib.accountValues.return_value = [
        MagicMock(account="DU123", tag="NetLiquidation", value="100000"),
        MagicMock(account="DU123", tag="AvailableFunds", value="50000"),
        MagicMock(account="DU123", tag="TotalCashValue", value="50000"),
    ]

    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)
    queue: asyncio.Queue[str] = asyncio.Queue()

    cfg = dataclasses.replace(test_config, strategy_limits={"IkarusFade": 0.15})
    imported = await run_csv_import(db, mock_ib, csv_file, queue, notifier, cfg)

    assert imported == ["101_IkarusFade_TER", "205_IkarusFade_TER"]
    assert queue.get_nowait() == "101_IkarusFade_TER"
    assert queue.get_nowait() == "205_IkarusFade_TER"


@pytest.mark.asyncio
async def test_batch_cash_budget_uses_margin_ratio_for_8_ikarus_orders(
    db: aiosqlite.Connection,
    test_config: Config,
    tmp_path: Path,
) -> None:
    """8 parallele IkarusFade-Orders nutzen im Margin-Modus Reg-T-Margin statt 100% Notional."""
    symbols = ["TER", "QCOM", "GLW", "CPRT", "FFIV", "FTNT", "ANET", "KLAC"]
    lines = [
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency"
    ]
    for idx, sym in enumerate(symbols, start=1):
        # Jede Order = 150 * 100 = 15.000 USD Notional -> 7.500 USD Reg-T-Margin (bei 2.0x)
        lines.append(
            f"30{idx}_IkarusFade_{sym},ENTRY,{sym},STK,SMART,DU123,SELL,150,LMT,100.00,DAY,IkarusFade,"
        )
    csv_file = tmp_path / "orders_2026_12_20.csv"
    csv_file.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["DU123"]
    mock_ib.isConnected.return_value = True
    mock_ib.positions.return_value = []
    mock_ib.accountValues.return_value = [
        MagicMock(account="DU123", tag="NetLiquidation", value="100000"),
        MagicMock(account="DU123", tag="AvailableFunds", value="50000"),
        MagicMock(account="DU123", tag="TotalCashValue", value="50000"),
    ]

    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)
    queue: asyncio.Queue[str] = asyncio.Queue()

    cfg = dataclasses.replace(test_config, strategy_limits={"IkarusFade": 0.15})
    imported = await run_csv_import(db, mock_ib, csv_file, queue, notifier, cfg)

    # Bei 50.000 AvailableFunds und 7.500 Margin je 15.000-Notional-Order:
    # 6 volle Orders (45.000 Margin) + 7. Order reduziert auf 100 Stk (5.000 Margin) = 7 importiert (statt nur 4!)
    assert len(imported) == 7


# ---------------------------------------------------------------------------
# 3. Long+Short-Netting Exit Sizing (worker.py)
# ---------------------------------------------------------------------------


def test_calculate_netting_exit_quantity_pure_cases() -> None:
    """Reine Mathematik für Long+Short-Netting und externe Defizite."""
    # Neutralisiert (+10 Long, -10 Short -> Broker 0)
    assert _calculate_netting_exit_quantity(
        "BUY", Decimal("10"), Decimal("0"), Decimal("0")
    ) == Decimal("10")
    assert _calculate_netting_exit_quantity(
        "SELL", Decimal("10"), Decimal("0"), Decimal("0")
    ) == Decimal("10")
    # Teil-Netting (+15 Long, -10 Short -> Broker +5)
    assert _calculate_netting_exit_quantity(
        "BUY", Decimal("10"), Decimal("5"), Decimal("5")
    ) == Decimal("10")
    assert _calculate_netting_exit_quantity(
        "SELL", Decimal("15"), Decimal("5"), Decimal("5")
    ) == Decimal("15")
    # Externer Short-Buy-In (DB -50, Broker 0) -> BUY-Exit wird 0 (storniert)
    assert _calculate_netting_exit_quantity(
        "BUY", Decimal("50"), Decimal("-50"), Decimal("0")
    ) == Decimal("0")


@pytest.mark.asyncio
async def test_adjust_exit_order_quantity_allows_cover_when_netted_to_zero(
    db: aiosqlite.Connection,
) -> None:
    """Bei +10 AAPL Long und -10 AAPL Short (IBKR-Netto = 0) wird EXIT BUY 10 OPG NICHT storniert."""
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES
            (100, 'TG_LONG_AAPL', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Filled'),
            (200, 'TG_SHORT_AAPL', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LMT', 'Filled'),
            (-201, 'TG_SHORT_AAPL', 'DU123', 'EXIT', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'MKT', 'Created')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency)
        VALUES ('E_LONG', 100, '200.0', '10', 'USD'),
               ('E_SHORT', 200, '210.0', '10', 'USD')
        """
    )
    await db.commit()

    # IBKR meldet Netto-Position 0 (oder leere Positionsliste für AAPL)
    mock_ib = MagicMock()
    mock_ib.positions.return_value = []
    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)

    exit_child = OrderRow(
        order_id=-201,
        perm_id=None,
        parent_id=200,
        trade_group_id="TG_SHORT_AAPL",
        account_id="DU123",
        bracket_role="EXIT",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=10,
        order_type="MKT",
        target_price=None,
        tif="OPG",
        strategy_name="IkarusFade",
        status="Created",
    )

    should_continue, updated_child = await _adjust_exit_order_quantity(
        db, mock_ib, exit_child, notifier
    )

    assert should_continue is True
    assert updated_child.quantity == 10
    assert updated_child.status == "Created"


@pytest.mark.asyncio
async def test_adjust_exit_order_quantity_cancels_on_external_short_buy_in(
    db: aiosqlite.Connection,
) -> None:
    """Bei externem Buy-In eines reinen Shorts (DB -50, Broker 0) wird EXIT BUY 50 storniert."""
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES
            (300, 'TG_SHORT_TER', 'DU123', 'ENTRY', 'TER', 'STK', 'SMART', 'SELL', 50, 'LMT', 'Filled'),
            (-301, 'TG_SHORT_TER', 'DU123', 'EXIT', 'TER', 'STK', 'SMART', 'BUY', 50, 'MKT', 'Created')
        """
    )
    await db.execute(
        "INSERT INTO executions (exec_id, order_id, price, qty, currency) VALUES ('E_TER', 300, '120.0', '50', 'USD')"
    )
    await db.commit()

    mock_ib = MagicMock()
    mock_ib.positions.return_value = []
    notifier = MagicMock()
    notifier.send_importer_info = AsyncMock(return_value=True)

    exit_child = OrderRow(
        order_id=-301,
        perm_id=None,
        parent_id=300,
        trade_group_id="TG_SHORT_TER",
        account_id="DU123",
        bracket_role="EXIT",
        symbol="TER",
        sec_type="STK",
        exchange="SMART",
        action="BUY",
        quantity=50,
        order_type="MKT",
        target_price=None,
        tif="OPG",
        strategy_name="IkarusFade",
        status="Created",
    )

    should_continue, updated_child = await _adjust_exit_order_quantity(
        db, mock_ib, exit_child, notifier
    )

    assert should_continue is False
    assert updated_child.status == "Cancelled"


# ---------------------------------------------------------------------------
# 4. Short & Netting Recovery (recovery.py)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reconcile_external_short_buy_in_and_settlement(
    db: aiosqlite.Connection,
) -> None:
    """Externer Short-Buy-In (DB -50, Broker 0) storniert BUY-Children und rechnet Short-PnL ab."""
    await db.execute(
        """
        INSERT INTO orders (order_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES
            (400, NULL, 'TG_SHORT_QCOM', 'DU123', 'ENTRY', 'QCOM', 'STK', 'SMART', 'SELL', 50, 'LMT', '180.00', 'Filled'),
            (401, 400, 'TG_SHORT_QCOM', 'DU123', 'SL', 'QCOM', 'STK', 'SMART', 'BUY', 50, 'STP', '195.00', 'PreSubmitted')
        """
    )
    await db.execute(
        "INSERT INTO executions (exec_id, order_id, price, qty, commission, currency) VALUES ('E_QCOM', 400, '180.00', '50', '1.00', 'USD')"
    )
    await db.commit()

    # Broker meldet 0 Position und einen verifizierten BOT-Fill zu 170.00 (Gewinn-Short!)
    pos_zero = MagicMock(
        position=0.0,
        account="DU123",
        avgCost=0.0,
        contract=MagicMock(
            secType="STK",
            exchange="SMART",
            symbol="QCOM",
            localSymbol="QCOM",
            currency="USD",
        ),
    )
    bot_fill = MagicMock(
        contract=MagicMock(symbol="QCOM", localSymbol="QCOM"),
        execution=MagicMock(side="BOT", price=170.0, shares=50.0),
        commissionReport=MagicMock(commission=1.0),
    )

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [pos_zero]
    mock_ib.fills.return_value = [bot_fill]
    mock_ib.cancelOrder = MagicMock()

    notifier = MagicMock()
    notifier.is_active = False
    notifier.send_external_liquidation_alert = AsyncMock(return_value=True)

    async def trigger_settlement(tg_id: str, acct_id: str) -> None:
        await settle_trade_group(db, tg_id, acct_id, notifier=None)

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=notifier,
        trigger_settlement_callback=trigger_settlement,
    )

    # Child SL muss storniert sein
    async with db.execute("SELECT status FROM orders WHERE order_id = 401") as cur:
        sl_row = await cur.fetchone()
    assert sl_row is not None and sl_row["status"] == "Cancelled"
    mock_ib.cancelOrder.assert_called_once()

    # Settlement: Short Entry 180 -> Exit 170, 50 Stk = +500 - 2 Comm = +498.00
    async with db.execute(
        "SELECT avg_entry_price, avg_exit_price, net_pnl FROM trades_settlement WHERE trade_group_id = 'TG_SHORT_QCOM'"
    ) as cur:
        ts_row = await cur.fetchone()
    assert ts_row is not None
    assert Decimal(str(ts_row["avg_entry_price"])) == Decimal("180.00")
    assert Decimal(str(ts_row["avg_exit_price"])) == Decimal("170.00")
    assert Decimal(str(ts_row["net_pnl"])) == Decimal("498.00")


@pytest.mark.asyncio
async def test_reconcile_unassigned_short_creates_sell_entry(
    db: aiosqlite.Connection,
) -> None:
    """Unbekannte Short-Position beim Broker (-20) erzeugt synthetischen ENTRY SELL mit positiver Menge 20."""
    pos_short = MagicMock(
        position=-20.0,
        account="DU123",
        avgCost=95.50,
        contract=MagicMock(
            secType="STK",
            exchange="SMART",
            symbol="GLW",
            localSymbol="GLW",
            currency="USD",
        ),
    )
    mock_ib = MagicMock()
    mock_ib.positions.return_value = [pos_short]
    notifier = MagicMock()
    notifier.send_unassigned_position_recovered = AsyncMock(return_value=True)

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=notifier,
    )

    async with db.execute(
        "SELECT action, quantity, status FROM orders WHERE symbol = 'GLW' AND bracket_role = 'ENTRY'"
    ) as cur:
        order_row = await cur.fetchone()
    assert order_row is not None
    assert order_row["action"] == "SELL"
    assert order_row["quantity"] == 20
    assert order_row["status"] == "Filled"


@pytest.mark.asyncio
async def test_reconcile_group_scoped_orphan_cancel_protects_opposite_strategy(
    db: aiosqlite.Connection,
) -> None:
    """Bei Long+Short auf AAPL schützt ein externes Long-Defizit die Child-Orders der Short-Strategie."""
    await db.execute(
        """
        INSERT INTO orders (order_id, parent_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, status)
        VALUES
            (500, NULL, 'TG_LONG', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', 'Filled'),
            (501, 500, 'TG_LONG', 'DU123', 'SL', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'STP', 'PreSubmitted'),
            (600, NULL, 'TG_SHORT', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LMT', 'Filled'),
            (601, 600, 'TG_SHORT', 'DU123', 'SL', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'STP', 'PreSubmitted')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, currency)
        VALUES ('E_L', 500, '200.0', '10', 'USD'),
               ('E_S', 600, '210.0', '10', 'USD')
        """
    )
    await db.commit()

    # Long wurde extern geschlossen -> Broker meldet nun -10 (nur noch Short offen)
    pos_net_short = MagicMock(
        position=-10.0,
        account="DU123",
        avgCost=210.0,
        contract=MagicMock(
            secType="STK",
            exchange="SMART",
            symbol="AAPL",
            localSymbol="AAPL",
            currency="USD",
        ),
    )
    mock_ib = MagicMock()
    mock_ib.positions.return_value = [pos_net_short]
    mock_ib.fills.return_value = []
    mock_ib.cancelOrder = MagicMock()
    notifier = MagicMock()
    notifier.send_external_liquidation_alert = AsyncMock(return_value=True)

    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=notifier,
    )

    async with db.execute(
        "SELECT order_id, status FROM orders WHERE order_id IN (501, 601)"
    ) as cur:
        statuses = {row["order_id"]: row["status"] for row in await cur.fetchall()}

    assert statuses[501] == "Cancelled"
    assert statuses[601] == "PreSubmitted"


@pytest.mark.asyncio
async def test_indirect_entry_fill_guard_respects_direction_and_netting(
    db: aiosqlite.Connection,
) -> None:
    """Bestehender Long +10 AAPL darf ungefüllten Short-Entry -10 nicht als Filled markieren."""
    await db.execute(
        """
        INSERT INTO orders (order_id, trade_group_id, account_id, bracket_role, symbol, sec_type, exchange, action, quantity, order_type, target_price, status)
        VALUES
            (800, 'TG_LONG', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'BUY', 10, 'LMT', '200.0', 'Filled'),
            (801, 'TG_SHORT', 'DU123', 'ENTRY', 'AAPL', 'STK', 'SMART', 'SELL', 10, 'LMT', '215.0', 'Submitted')
        """
    )
    await db.execute(
        "INSERT INTO executions (exec_id, order_id, price, qty, currency) VALUES ('E_L800', 800, '200.0', '10', 'USD')"
    )
    await db.commit()

    short_entry = OrderRow(
        order_id=801,
        perm_id=None,
        parent_id=None,
        trade_group_id="TG_SHORT",
        account_id="DU123",
        bracket_role="ENTRY",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        action="SELL",
        quantity=10,
        order_type="LMT",
        target_price=Decimal("215.0"),
        tif="DAY",
        strategy_name="IkarusFade",
        status="Submitted",
    )

    # Fall A: Broker hält unverändert +10 (Short wurde NICHT gefüllt) -> False
    pos_long = MagicMock(
        position=10.0,
        account="DU123",
        contract=MagicMock(symbol="AAPL", localSymbol="AAPL"),
    )
    mock_ib = MagicMock()
    mock_ib.positions.return_value = [pos_long]
    mock_ib.fills.return_value = []
    notifier = MagicMock()
    notifier.send_order_filled = AsyncMock(return_value=True)

    recovered_unfilled = await _try_recover_indirect_entry_fill(
        db, short_entry, [short_entry], {}, {}, mock_ib, notifier
    )
    assert recovered_unfilled is False

    # Fall B: Broker hält jetzt 0 (Short -10 wurde gefüllt und hat +10 neutralisiert!) -> True
    pos_zero = MagicMock(
        position=0.0,
        account="DU123",
        contract=MagicMock(symbol="AAPL", localSymbol="AAPL"),
    )
    mock_ib.positions.return_value = [pos_zero]
    recovered_filled = await _try_recover_indirect_entry_fill(
        db, short_entry, [short_entry], {}, {}, mock_ib, notifier
    )
    assert recovered_filled is True


# ---------------------------------------------------------------------------
# 5. Flex-Query Matcher: Same-Day-Re-Entry & Long+Short-Netting
# ---------------------------------------------------------------------------


def test_flex_matcher_allows_stage2_exact_match_despite_same_day_reentry() -> None:
    """Stufe-2-OrderID-Match auf alten Short-Exit darf durch aktiven Same-Day-Re-Entry nicht blockiert werden."""
    old_short = HistoricalTradeContext(
        account_id="DU123",
        trade_group_id="101_IkarusFade_TER",
        symbol="TER",
        action="SELL",
        quantity=Decimal("50"),
        entry_date="2026-12-19",
        order_ids=(501, 502),
        perm_ids=(9001, 9002),
        parent_order_id=501,
        is_settled=False,
    )
    exit_trade = FlexTradeRecord(
        account_id="DU123",
        trade_id="FLEX_T1",
        symbol="TER",
        sec_type="STK",
        exchange="SMART",
        date_time="20261220;093001",
        buy_sell="BUY",
        quantity=Decimal("50"),
        price=Decimal("118.00"),
        total_commission=Decimal("-1.00"),
        currency="USD",
        ib_order_id="9002",
    )

    # Broker hält -50 wegen neuem Same-Day-Re-Entry (205_IkarusFade_TER)
    actions = match_flex_trades(
        trades=[exit_trade],
        historical_trades=[old_short],
        existing_exec_ids=set(),
        broker_positions={"TER": Decimal("-50")},
    )
    assert len(actions) == 1
    assert actions[0].action_type == "MISSING_EXIT"
    assert actions[0].matched_trade_group_id == "101_IkarusFade_TER"


def test_flex_matcher_stage4_directional_broker_holding_guard() -> None:
    """Stufe-4-Heuristik: Offener Long blockiert Short-Exit nicht; offener Short blockiert Short-Exit weiterhin."""
    open_short = HistoricalTradeContext(
        account_id="DU123",
        trade_group_id="101_IkarusFade_AAPL",
        symbol="AAPL",
        action="SELL",
        quantity=Decimal("10"),
        entry_date="2026-12-19",
        parent_order_id=600,
        is_settled=False,
    )
    exit_trade = FlexTradeRecord(
        account_id="DU123",
        trade_id="FLEX_T2",
        symbol="AAPL",
        sec_type="STK",
        exchange="SMART",
        date_time="20261220;093001",
        buy_sell="BUY",
        quantity=Decimal("10"),
        price=Decimal("205.00"),
        total_commission=Decimal("-1.00"),
        currency="USD",
    )

    # Gegenrichtung (+10 Long beim Broker) -> Short-Exit darf nachgebucht werden
    actions_opposite = match_flex_trades(
        trades=[exit_trade],
        historical_trades=[open_short],
        existing_exec_ids=set(),
        broker_positions={"AAPL": Decimal("10")},
    )
    assert actions_opposite[0].action_type == "MISSING_EXIT"

    # Gleiche Richtung (-10 Short beim Broker) -> weiterhin sicher BROKER_HOLDING_ACTIVE
    actions_same = match_flex_trades(
        trades=[exit_trade],
        historical_trades=[open_short],
        existing_exec_ids=set(),
        broker_positions={"AAPL": Decimal("-10")},
    )
    assert actions_same[0].action_type == "BROKER_HOLDING_ACTIVE"
