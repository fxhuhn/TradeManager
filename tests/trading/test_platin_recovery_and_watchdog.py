"""Unit- und Integrationstests für Migration 007, Zero-Fake-Executions, Callbacks & WAN-Watchdog."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.core.config import FlexQueryConfig
from app.main import should_escalate_wan_outage
from app.services.flex_query.models import FlexTradeRecord
from app.services.flex_query.service import FlexReconciliationService
from app.trading.callbacks import is_disconnect_inactive_status
from app.trading.recovery import (
    _resolve_external_exit_price,
    reconcile_broker_positions,
)
from app.trading.settlement import settle_trade_group


@pytest.mark.asyncio
async def test_migration_007_allows_terminal_history_and_blocks_active_duplicates(
    db,
) -> None:
    """Migration 007 erlaubt Cancelled+Filled und Filled+Filled, blockiert aber doppelte aktive Intents."""
    # Historische Cancelled EXIT/MKT Order (wie META 2867)
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (2867, 121320404, NULL, '1985_META', 'U1', 'EXIT', 'META', 'STK', 'SMART', 'SELL', 7, 'MKT', NULL, 'Cancelled')
        """
    )
    # Neue Filled EXIT/MKT Order für dieselbe Gruppe darf nicht mehr an UNIQUE scheitern
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (-100, NULL, NULL, '1985_META', 'U1', 'EXIT', 'META', 'STK', 'SMART', 'SELL', 4, 'MKT', '680.0', 'Filled')
        """
    )
    # Zweite Filled EXIT/MKT Order (Teilausführung / Flex-Nachbuchung) ist ebenfalls zulässig
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (-101, NULL, NULL, '1985_META', 'U1', 'EXIT', 'META', 'STK', 'SMART', 'SELL', 3, 'MKT', '681.0', 'Filled')
        """
    )
    # Aktive PreSubmitted Order anlegen
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status
        ) VALUES (3001, 555, NULL, '2000_AAPL', 'U1', 'EXIT', 'MKT', 'STK', 'SMART', 'SELL', 10, 'MKT', NULL, 'PreSubmitted')
        """
    )
    await db.commit()

    # Zweite aktive Order mit gleichem Tupel muss weiterhin geblockt werden
    with pytest.raises(sqlite3.IntegrityError):
        await db.execute(
            """
            INSERT INTO orders (
                order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
                symbol, sec_type, exchange, action, quantity, order_type, target_price, status
            ) VALUES (3002, NULL, NULL, '2000_AAPL', 'U1', 'EXIT', 'MKT', 'STK', 'SMART', 'SELL', 10, 'MKT', NULL, 'Created')
            """
        )


@pytest.mark.asyncio
async def test_zero_fake_executions_recovery_then_flex_settlement_including_zero_pct_trade(
    db,
) -> None:
    """End-to-End: Recovery ohne TWS-Fill bucht keine Fake-Execution; Flex rechnet exakt (auch bei 0%-Trade) ab."""
    await db.execute(
        """
        INSERT INTO orders (
            order_id, perm_id, parent_id, trade_group_id, account_id, bracket_role,
            symbol, sec_type, exchange, action, quantity, order_type, target_price, status, transmitted_at
        ) VALUES (2740, 1001, NULL, '1981_DipBuyer_BBY', 'U1', 'ENTRY', 'BBY', 'STK', 'SMART', 'BUY', 53, 'LMT', '94.09', 'Filled', '2026-12-16 15:30:00')
        """
    )
    await db.execute(
        """
        INSERT INTO executions (exec_id, order_id, price, qty, commission, currency, executed_at)
        VALUES ('E_BBY_ENTRY', 2740, '94.09', '53', '2.0', 'USD', '2026-12-16 15:30:00')
        """
    )
    await db.commit()

    other_pos = MagicMock()
    other_pos.position = 10.0
    other_pos.contract.secType = "STK"
    other_pos.contract.symbol = "MU"
    other_pos.contract.localSymbol = "MU"
    other_pos.contract.currency = "USD"
    other_pos.account = "U1"
    other_pos.avgCost = 300.0

    mock_ib = MagicMock()
    mock_ib.positions.return_value = [other_pos]
    mock_ib.fills.return_value = []
    mock_notifier = MagicMock()
    mock_notifier.send_external_liquidation_alert = AsyncMock(return_value=True)
    mock_trigger_settlement = AsyncMock()

    # 1. Recovery-Lauf: Kein TWS-Fill -> Pending-Flex EXIT-Order (target_price=NULL), 0 Fake-Executions
    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
    )
    mock_trigger_settlement.assert_not_called()
    assert (
        mock_notifier.send_external_liquidation_alert.call_args[1][
            "pending_flex_settlement"
        ]
        is True
    )

    # 2. Zweiter Recovery-Lauf darf KEIN erneutes Defizit auslösen
    mock_notifier.send_external_liquidation_alert.reset_mock()
    await reconcile_broker_positions(
        database_connection=db,
        interactive_brokers_session=mock_ib,
        notifier=mock_notifier,
        trigger_settlement_callback=mock_trigger_settlement,
    )
    mock_notifier.send_external_liquidation_alert.assert_not_called()

    # 3. Direktes Settlement lehnt ab, solange kein echter Exit-Fill existiert
    assert await settle_trade_group(db, "1981_DipBuyer_BBY", "U1") is False

    # 4. Flex Query liefert den echten Exit (sogar als 0%-Trade mit identischem Kurs 94.09!)
    flex_service = FlexReconciliationService(
        db=db,
        config=FlexQueryConfig(enabled=True),
        notifier=None,
        interactive_brokers_session=mock_ib,
    )
    historical = await flex_service.fetch_historical_trades()
    flex_trade = FlexTradeRecord(
        account_id="U1",
        trade_id="FLEX_BBY_999",
        symbol="BBY",
        sec_type="STK",
        date_time="20261218;160000",
        buy_sell="SELL",
        quantity=Decimal("53"),
        price=Decimal("94.09"),
        total_commission=Decimal("-2.0"),
        currency="USD",
        exchange="NYSE",
    )
    reconciled, settled = await flex_service.reconcile_trades((flex_trade,), historical)
    assert reconciled == 1
    assert settled == 1

    # Verifikation: Pending-Flex-Order wurde aktualisiert (kein doppelter EXIT) & Settlement korrekt
    async with db.execute(
        "SELECT COUNT(*), MAX(target_price) FROM orders WHERE trade_group_id = '1981_DipBuyer_BBY' AND bracket_role = 'EXIT'"
    ) as cursor:
        row = await cursor.fetchone()
        assert row[0] == 1
        assert Decimal(str(row[1])) == Decimal("94.09")

    async with db.execute(
        "SELECT avg_entry_price, avg_exit_price, total_commissions, net_pnl FROM trades_settlement WHERE trade_group_id = '1981_DipBuyer_BBY'"
    ) as cursor:
        settlement_row = await cursor.fetchone()
        assert settlement_row is not None
        assert Decimal(str(settlement_row["total_commissions"])) == Decimal("4.0")
        assert Decimal(str(settlement_row["net_pnl"])) == Decimal("-4.0")


@pytest.mark.asyncio
async def test_resolve_external_exit_price_enforces_exit_side_and_vwap() -> None:
    """_resolve_external_exit_price ignoriert Same-Day-BOT-Fills bei Longs und berechnet VWAP über SLD-Fills."""
    bot_fill = MagicMock()
    bot_fill.contract.symbol = "AAPL"
    bot_fill.contract.localSymbol = "AAPL"
    bot_fill.execution.side = "BOT"
    bot_fill.execution.price = 330.0
    bot_fill.execution.shares = 10
    bot_fill.commissionReport = None

    # Nur BOT-Fill vorhanden -> für Long (entry_action=BUY) NICHT verifiziert!
    mock_ib_only_bot = MagicMock()
    mock_ib_only_bot.fills.return_value = [bot_fill]
    res_unverified = await _resolve_external_exit_price(
        mock_ib_only_bot, "AAPL", entry_action="BUY"
    )
    assert res_unverified.has_verified_fill is False
    assert res_unverified.price is None

    # Zwei SLD-Teilfills -> exakter VWAP und aufsummierte Kommission
    sld_1 = MagicMock()
    sld_1.contract.symbol = "AAPL"
    sld_1.contract.localSymbol = "AAPL"
    sld_1.execution.side = "SLD"
    sld_1.execution.price = 336.0
    sld_1.execution.shares = 4
    sld_1.commissionReport.commission = 1.0

    sld_2 = MagicMock()
    sld_2.contract.symbol = "AAPL"
    sld_2.contract.localSymbol = "AAPL"
    sld_2.execution.side = "SLD"
    sld_2.execution.price = 338.0
    sld_2.execution.shares = 6
    sld_2.commissionReport.commission = 1.5

    mock_ib_mixed = MagicMock()
    mock_ib_mixed.fills.return_value = [bot_fill, sld_1, sld_2]
    res_verified = await _resolve_external_exit_price(
        mock_ib_mixed, "AAPL", entry_action="BUY"
    )
    assert res_verified.has_verified_fill is True
    assert res_verified.price == Decimal("337.2000")
    assert res_verified.commission == Decimal("2.5")


def test_is_disconnect_inactive_status() -> None:
    """Prüft die reine Erkennung von Disconnect-bedingten Inactive-Statusmeldungen."""
    assert is_disconnect_inactive_status("Inactive", "Disconnected", True) is True
    assert is_disconnect_inactive_status("Inactive", "", False) is True
    assert is_disconnect_inactive_status("Inactive", "Order rejected", True) is False
    assert is_disconnect_inactive_status("Cancelled", "Disconnected", False) is False


def test_should_escalate_wan_outage_windows_and_repeats() -> None:
    """WAN-Watchdog eskaliert nur Mo–Fr 06:30–22:30 Berlin nach Schwelle und Wiederholungsintervall."""
    # Freitag 10:35 CET (= 09:35 UTC), Ausfall seit 10:24 CET (11 Min > 10 Min) -> Eskalation!
    fri_since = datetime(2026, 12, 18, 9, 24, tzinfo=UTC)
    fri_now = datetime(2026, 12, 18, 9, 35, tzinfo=UTC)
    assert should_escalate_wan_outage(fri_since, fri_now, 600, None, 3600) is True

    # Unter Schwelle (5 Min) -> False
    fri_early = datetime(2026, 12, 18, 9, 29, tzinfo=UTC)
    assert should_escalate_wan_outage(fri_since, fri_early, 600, None, 3600) is False

    # Wiederholungs-Cooldown noch aktiv (30 Min nach Erstalarm) -> False
    fri_repeat_too_soon = datetime(2026, 12, 18, 10, 5, tzinfo=UTC)
    assert (
        should_escalate_wan_outage(fri_since, fri_repeat_too_soon, 600, fri_now, 3600)
        is False
    )

    # Nach 60 Min Cooldown -> True
    fri_repeat_due = datetime(2026, 12, 18, 10, 36, tzinfo=UTC)
    assert (
        should_escalate_wan_outage(fri_since, fri_repeat_due, 600, fri_now, 3600)
        is True
    )

    # Nächtliches Reset-Fenster (Freitag 03:55 CET = 02:55 UTC) -> False
    night_since = datetime(2026, 12, 18, 2, 39, tzinfo=UTC)
    night_now = datetime(2026, 12, 18, 2, 55, tzinfo=UTC)
    assert should_escalate_wan_outage(night_since, night_now, 600, None, 3600) is False

    # Wochenende (Samstag 11:00 CET = 10:00 UTC) -> False
    sat_since = datetime(2026, 12, 19, 9, 0, tzinfo=UTC)
    sat_now = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    assert should_escalate_wan_outage(sat_since, sat_now, 600, None, 3600) is False
