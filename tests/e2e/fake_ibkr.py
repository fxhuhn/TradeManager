"""Zustandshaltender Fake-IBKR-Adapter ausschließlich an der äußersten ib_async-Grenze.

Nutzt echte eventkit.Event-Instanzen (aeventkit), sodass TwsCallbacksManager.register_all()
unverändert via .connect(...) bindet und reale Status-/Fill-/Commission-/Error-Events empfängt.
"""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from eventkit import Event


class _FakeClient:
    """Minimale Client-Nachbildung für fortlaufende TWS-Order-IDs."""

    def __init__(self, start_order_id: int = 1000) -> None:
        self._next_id = start_order_id

    def getReqId(self) -> int:
        """Vergibt die nächste fortlaufende TWS-Order-ID."""
        order_id = self._next_id
        self._next_id += 1
        return order_id


class StatefulFakeIBKR:
    """Zustandshaltender Fake-Broker für ungemockte E2E-Pipeline-Tests."""

    def __init__(
        self,
        account_id: str = "DU123456",
        net_liquidation: str = "100000.00",
        available_funds: str = "60000.00",
        total_cash: str = "60000.00",
        maint_margin: str = "15000.00",
    ) -> None:
        self.account_id = account_id
        self.connected = True
        self.client = _FakeClient(start_order_id=1000)
        self._next_perm_id = 500000

        # Echte eventkit.Event-Signale (identisch zu ib_async.IB)
        self.connectedEvent: Event = Event()
        self.orderStatusEvent: Event = Event()
        self.execDetailsEvent: Event = Event()
        self.commissionReportEvent: Event = Event()
        self.errorEvent: Event = Event()
        self.disconnectedEvent: Event = Event()

        # Interner Broker-Zustand
        self.trades_by_order_id: dict[int, SimpleNamespace] = {}
        self.cancelled_order_ids: list[int] = []
        self.broker_positions: list[SimpleNamespace] = []
        self.broker_fills: list[SimpleNamespace] = []
        self.inject_error_1100_on_next_place: bool = False

        self._account_values: list[SimpleNamespace] = [
            SimpleNamespace(
                account=account_id,
                tag="NetLiquidation",
                value=net_liquidation,
                currency="USD",
            ),
            SimpleNamespace(
                account=account_id,
                tag="AvailableFunds",
                value=available_funds,
                currency="USD",
            ),
            SimpleNamespace(
                account=account_id,
                tag="TotalCashValue",
                value=total_cash,
                currency="USD",
            ),
            SimpleNamespace(
                account=account_id,
                tag="MaintMarginReq",
                value=maint_margin,
                currency="USD",
            ),
            SimpleNamespace(
                account=account_id, tag="Cushion", value="0.60", currency=""
            ),
            SimpleNamespace(
                account=account_id, tag="BuyingPower", value="240000.00", currency="USD"
            ),
            SimpleNamespace(
                account=account_id,
                tag="ExcessLiquidity",
                value="60000.00",
                currency="USD",
            ),
        ]

    def isConnected(self) -> bool:
        """Gibt den aktuellen Socket-Verbindungsstatus zurück."""
        return self.connected

    def managedAccounts(self) -> list[str]:
        """Liefert die verwalteten Konten."""
        return [self.account_id]

    def accountValues(self, account: str = "") -> list[SimpleNamespace]:
        """Liefert die Kontowerte für das angefragte Konto."""
        if account and account != self.account_id:
            return []
        return list(self._account_values)

    async def accountSummaryAsync(self, account: str = "") -> list[SimpleNamespace]:
        """Asynchrone Variante der Kontowerte."""
        return self.accountValues(account)

    async def qualifyContractsAsync(self, *contracts: Any) -> list[Any]:
        """Qualifiziert Kontrakte mit deterministischer conId."""
        qualified: list[Any] = []
        for index, contract in enumerate(contracts, start=1):
            if not getattr(contract, "conId", 0):
                contract.conId = 9000 + index
            qualified.append(contract)
        return qualified

    async def whatIfOrderAsync(self, contract: Any, order: Any) -> SimpleNamespace:
        """Simuliert eine erfolgreiche Pre-Trade-Margin-Prüfung."""
        _ = (contract, order)
        return SimpleNamespace(
            status="PreSubmitted",
            initMarginBefore="15000.0",
            maintMarginBefore="15000.0",
            equityWithLoanBefore="100000.0",
            initMarginChange="5000.0",
            maintMarginChange="5000.0",
            initMarginAfter="20000.0",
            maintMarginAfter="20000.0",
            equityWithLoanAfter="100000.0",
            warningText="",
        )

    def placeOrder(self, contract: Any, order: Any) -> SimpleNamespace:
        """Platziert eine Order im Fake-Broker und emittiert ggf. Error 1100 oder PreSubmitted."""
        order_id = getattr(order, "orderId", 0) or self.client.getReqId()
        order.orderId = order_id

        if self.inject_error_1100_on_next_place:
            self.inject_error_1100_on_next_place = False
            order_status = SimpleNamespace(
                orderId=order_id,
                permId=0,
                status="PendingSubmit",
                filled=0.0,
                remaining=float(order.totalQuantity),
                avgFillPrice=0.0,
                whyHeld="",
            )
            trade = SimpleNamespace(
                contract=contract,
                order=order,
                orderStatus=order_status,
                fills=[],
                log=[],
            )
            self.trades_by_order_id[order_id] = trade
            # WAN-Verbindungsabbruch während der Übermittlung simulieren
            self.errorEvent.emit(
                -1, 1100, "Connectivity between IB and TWS has been lost.", contract
            )
            return trade

        perm_id = self._next_perm_id
        self._next_perm_id += 1
        order.permId = perm_id
        order_status = SimpleNamespace(
            orderId=order_id,
            permId=perm_id,
            status="PreSubmitted",
            filled=0.0,
            remaining=float(order.totalQuantity),
            avgFillPrice=0.0,
            whyHeld="",
        )
        trade = SimpleNamespace(
            contract=contract,
            order=order,
            orderStatus=order_status,
            fills=[],
            log=[],
        )
        self.trades_by_order_id[order_id] = trade
        self.orderStatusEvent.emit(trade)
        return trade

    def cancelOrder(self, order: Any) -> None:
        """Storniert eine Order im Fake-Broker."""
        order_id = getattr(order, "orderId", 0)
        self.cancelled_order_ids.append(order_id)
        trade = self.trades_by_order_id.get(order_id)
        if trade is not None:
            trade.orderStatus.status = "Cancelled"
            self.orderStatusEvent.emit(trade)

    def openTrades(self) -> list[SimpleNamespace]:
        """Liefert alle noch offenen Orders."""
        return [
            t
            for t in self.trades_by_order_id.values()
            if t.orderStatus.status in ("PendingSubmit", "Submitted", "PreSubmitted")
        ]

    async def reqOpenOrdersAsync(self) -> list[SimpleNamespace]:
        """Asynchrone Abfrage offener Orders."""
        return self.openTrades()

    async def reqCompletedOrdersAsync(
        self, apiOnly: bool = False
    ) -> list[SimpleNamespace]:
        """Asynchrone Abfrage abgeschlossener Orders."""
        _ = apiOnly
        return [
            t
            for t in self.trades_by_order_id.values()
            if t.orderStatus.status in ("Filled", "Cancelled")
        ]

    def fills(self) -> list[SimpleNamespace]:
        """Liefert alle gecachten Fills (identisch zu ib_async.IB.fills())."""
        return list(self.broker_fills)

    async def reqExecutionsAsync(self, execFilter: Any = None) -> list[SimpleNamespace]:
        """Liefert alle bekannten Fills."""
        _ = execFilter
        return list(self.broker_fills)

    def positions(self, account: str = "") -> list[SimpleNamespace]:
        """Liefert aktuelle Broker-Positionen."""
        if account and account != self.account_id:
            return []
        return list(self.broker_positions)

    async def emit_fill(
        self,
        order_id: int,
        exec_id: str,
        shares: float,
        price: float,
        commission: float,
        is_final: bool = True,
        currency: str = "USD",
    ) -> None:
        """Simuliert eine (Teil-)Ausführung inkl. CommissionReport und OrderStatus."""
        import asyncio

        trade = self.trades_by_order_id[order_id]
        trade.orderStatus.filled += shares
        trade.orderStatus.remaining = max(
            0.0, float(trade.order.totalQuantity) - trade.orderStatus.filled
        )
        trade.orderStatus.avgFillPrice = price
        if is_final:
            trade.orderStatus.status = "Filled"

        side = "BOT" if trade.order.action == "BUY" else "SLD"
        execution = SimpleNamespace(
            execId=exec_id,
            orderId=order_id,
            permId=trade.orderStatus.permId,
            acctNumber=self.account_id,
            side=side,
            shares=shares,
            price=price,
            time=datetime.now(UTC),
        )
        comm_report = SimpleNamespace(
            execId=exec_id,
            commission=commission,
            currency=currency,
        )
        fill = SimpleNamespace(
            contract=trade.contract,
            execution=execution,
            commissionReport=comm_report,
            time=execution.time,
        )
        trade.fills.append(fill)
        self.broker_fills.append(fill)

        self.execDetailsEvent.emit(trade, fill)
        await asyncio.sleep(0.08)
        self.commissionReportEvent.emit(trade, fill, comm_report)
        await asyncio.sleep(0.08)
        if is_final:
            self.orderStatusEvent.emit(trade)
