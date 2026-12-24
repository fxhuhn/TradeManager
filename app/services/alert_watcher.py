"""
Überwachungs- und Alert-Watcher-Hintergrunddienste.

Periodische Hintergrundprozesse zur Erkennung hängender Orders (Dead Orders),
hoher Ausführungs-Slippage und Abgleich offener TWS-Order-Zustände.
"""

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import aiosqlite
import structlog
from ib_async import IB

from app.core.config import Config
from app.core.market_hours import (
    NEW_YORK_TIMEZONE,
    MarketScheduleProvider,
    MarketSessionSchedule,
)
from app.services.notifier import TelegramNotifier, build_tree_message
from app.trading.recovery import run_recovery

logger = structlog.get_logger()


@dataclass(frozen=True)
class DeadOrderMarketSession:
    """Container holding market session times and thresholds for dead order evaluation."""

    current_time_new_york: datetime
    market_open_today: datetime
    market_close_today: datetime
    new_york_timezone: ZoneInfo
    threshold_minutes: int


async def alert_watcher(
    db_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    notifier: TelegramNotifier,
    config: Config,
    interval_seconds: int = 60,
    dead_order_threshold_minutes: int = 15,
    max_slippage_percentage: float = 0.01,
    archive_dir: Path | None = None,
    market_schedule_service: MarketScheduleProvider | None = None,
) -> None:
    """
    Asynchroner Alert-Watcher-Hauptloop (Hintergrunddienst).

    Führt periodisch die Dead-Order-Überprüfung, Slippage-Kontrolle,
    Hanging-Order-Erkennung und Dateisystem-Scans nach .err-Archivdateien aus.
    """
    logger.info("Starting Alert Watcher background service", interval=interval_seconds)
    state = AlertState()
    resolved_archive_dir = (
        archive_dir if archive_dir is not None else Path("data/orders/archive")
    )

    while True:
        try:
            us_schedule = (
                await market_schedule_service.get_schedule("US_EQUITY")
                if market_schedule_service is not None
                else None
            )
            db = await db_factory()
            try:
                # 1. Dead Order Check
                await check_dead_orders(
                    db,
                    notifier,
                    state,
                    dead_order_threshold_minutes,
                    session_schedule=us_schedule,
                )
                # 2. Hohe Slippage Check
                await check_high_slippage(db, notifier, state, max_slippage_percentage)
                # 3. Hängende Created-Orders Check
                await check_hanging_orders(db, notifier, state, threshold_minutes=10)
                # 4. Archivierte Fehlerdateien (.err) Check
                await check_archived_error_files(resolved_archive_dir, notifier, state)
                # 5. Unbestätigte Submitted-Orders (perm_id=0) Check (24/7 Mo-Fr)
                await check_unconfirmed_submitted_orders(
                    db, notifier, state, threshold_minutes=5
                )
            finally:
                await db.close()
        except Exception as exception:
            logger.error("Unexpected error in Alert Watcher loop", error=str(exception))

        await asyncio.sleep(interval_seconds)


async def order_status_sync_loop(
    db_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    interactive_brokers: IB,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    trigger_settlement_callback: Callable[[str, str], Coroutine[Any, Any, None]],
    config: Config,
    interval_seconds: int = 300,
    is_broker_connected: Callable[[], bool] | None = None,
) -> None:
    """
    Asynchroner Hintergrunddienst für den periodischen Order-Zustandsabgleich.

    Gleicht den lokalen Order-Status periodisch mit der TWS ab (Active State Reconciliation).
    """
    logger.info(
        "Starting periodic order status reconciliation",
        interval=interval_seconds,
    )

    # Erste Wartezeit einhalten, da Recovery bereits beim Systemstart ausgeführt wurde
    await asyncio.sleep(interval_seconds)

    while True:
        try:
            db = await db_factory()
            try:
                await run_recovery(
                    database_connection=db,
                    interactive_brokers_session=interactive_brokers,
                    queue=queue,
                    notifier=notifier,
                    trigger_settlement_callback=trigger_settlement_callback,
                    config=config,
                    is_broker_connected=is_broker_connected,
                )
            finally:
                await db.close()
        except Exception as exception:
            logger.error(
                "Unexpected error in Order Status Sync loop",
                error=str(exception),
            )

        await asyncio.sleep(interval_seconds)


async def check_dead_orders(
    db: aiosqlite.Connection,
    notifier: TelegramNotifier,
    state: "AlertState",
    threshold_minutes: int = 15,
    current_time: datetime | None = None,
    session_schedule: MarketSessionSchedule | None = None,
) -> None:
    """
    Prüft, ob Orders im Status 'Submitted' hängen, deren Übermittlungszeitpunkt
    länger als `threshold_minutes` zurückliegt, unter Berücksichtigung der US-Handelszeiten.
    """
    new_york_timezone = NEW_YORK_TIMEZONE
    if current_time is None:
        current_time_new_york = datetime.now(new_york_timezone)
    elif current_time.tzinfo is None:
        current_time_new_york = current_time.replace(tzinfo=UTC).astimezone(
            new_york_timezone
        )
    else:
        current_time_new_york = current_time.astimezone(new_york_timezone)

    # 1. Keine Prüfung am Wochenende oder an Börsenfeiertagen (CLOSED)
    if current_time_new_york.weekday() >= 5:
        return
    if session_schedule is not None and session_schedule.is_closed:
        return

    if (
        session_schedule is not None
        and session_schedule.rth_open is not None
        and session_schedule.rth_close is not None
    ):
        market_open_today = session_schedule.rth_open.astimezone(new_york_timezone)
        market_close_today = session_schedule.rth_close.astimezone(new_york_timezone)
    else:
        market_open_today = current_time_new_york.replace(
            hour=9, minute=30, second=0, microsecond=0
        )
        market_close_today = current_time_new_york.replace(
            hour=16, minute=0, second=0, microsecond=0
        )
    # Erweitere das Überwachungsfenster um 30 Minuten, damit MOC-Orders nach
    # Börsenschluss (16:00 Uhr) geprüft werden können.
    extended_close_today = market_close_today + timedelta(minutes=30)

    # 2. Keine Prüfung außerhalb der regulären US-Handelszeiten (inkl. MOC-Puffer)
    if not (market_open_today <= current_time_new_york <= extended_close_today):
        return

    try:
        rows = await _fetch_submitted_orders(db)
    except Exception as exception:
        logger.error("Error during dead order check", error=str(exception))
        return

    session = DeadOrderMarketSession(
        current_time_new_york=current_time_new_york,
        market_open_today=market_open_today,
        market_close_today=market_close_today,
        new_york_timezone=new_york_timezone,
        threshold_minutes=threshold_minutes,
    )

    for row in rows:
        await _process_single_potential_dead_order(
            order_row=row,
            notifier=notifier,
            alert_state=state,
            session=session,
        )


async def _evaluate_and_alert_single_slippage_row(
    row: aiosqlite.Row,
    notifier: TelegramNotifier,
    state: "AlertState",
    max_slippage_percentage: float,
) -> None:
    """Evaluates slippage on an individual trade group entry and sends alert if excessive."""
    sec_type = (
        str(row["sec_type"]) if "sec_type" in row.keys() and row["sec_type"] else "STK"
    )
    if sec_type == "FUT":
        return

    target_price_raw = row["target_price"]
    if target_price_raw is None:
        return
    target_price = Decimal(str(target_price_raw))
    if target_price <= Decimal("0"):
        return

    avg_entry_price = Decimal(str(row["avg_entry_price"]))
    if avg_entry_price <= Decimal("0"):
        return

    # Guard against cross-asset scale mismatches (e.g. underlying stock target vs future fill)
    if abs(avg_entry_price - target_price) / target_price > Decimal("3.0"):
        return

    price_diff_slippage = Decimal(str(row["price_diff_slippage"]))

    # price_diff_slippage >= 0 means favorable execution (price improvement) or exact match.
    # High slippage alerts are only sent for adverse (negative) execution outcomes.
    if price_diff_slippage >= Decimal("0"):
        return

    abs_slippage = abs(price_diff_slippage)
    slippage_limit = avg_entry_price * Decimal(str(max_slippage_percentage))
    if abs_slippage <= slippage_limit:
        return

    trade_group_id = str(row["trade_group_id"])
    if state.is_group_reported(trade_group_id):
        return

    symbol = str(row["symbol"])
    slippage_pct = (abs_slippage / avg_entry_price) * Decimal("100")
    limit_pct = Decimal(str(max_slippage_percentage)) * Decimal("100")

    message_content = build_tree_message(
        title="HIGH SLIPPAGE",
        context=symbol,
        emoji="📉",
        rows=[
            ("Trade-Gruppe", f"<code>{trade_group_id}</code>"),
            (
                "Slippage",
                f"<code>{abs_slippage:.2f} ({slippage_pct:.2f}% Nachteil)</code>",
            ),
            (
                "Limit",
                f"<code>{slippage_limit:.2f} ({limit_pct:.2f}%)</code>",
            ),
        ],
    )
    logger.warning(
        "High adverse slippage detected",
        trade_group_id=trade_group_id,
        slippage=float(abs_slippage),
        slippage_pct=float(slippage_pct),
    )

    if await notifier.send_message(message_content):
        state.mark_group_reported(trade_group_id)


async def check_high_slippage(
    db: aiosqlite.Connection,
    notifier: TelegramNotifier,
    state: "AlertState",
    max_slippage_percentage: float = 0.01,
) -> None:
    """
    Prüft auf hohe nachteilige Slippage (Abweichung des realisierten Einstiegspreises vom Target).
    Ignoriert Preisverbesserungen (positive Slippage) und vergleicht nachteilige Slippage mit
    dem Grenzwert (avg_entry_price * max_slippage_percentage).
    """
    query = """
        SELECT ts.trade_group_id, ts.price_diff_slippage, ts.avg_entry_price, o.symbol, o.target_price, o.sec_type
        FROM trades_settlement ts
        JOIN orders o ON ts.trade_group_id = o.trade_group_id AND o.bracket_role = 'ENTRY'
    """
    try:
        async with db.execute(query) as cursor:
            async for row in cursor:
                await _evaluate_and_alert_single_slippage_row(
                    row=row,
                    notifier=notifier,
                    state=state,
                    max_slippage_percentage=max_slippage_percentage,
                )
    except Exception as exception:
        logger.error("Error during slippage check", error=str(exception))


class AlertState:
    """
    Hält den In-Memory-Status bereits gemeldeter Probleme.

    Dient dazu, redundante Telegram-Nachrichten zu unterbinden.
    """

    def __init__(self) -> None:
        self.reported_order_ids: set[int] = set()
        self.reported_trade_groups: set[str] = set()
        self.reported_error_files: set[str] = set()
        self.reported_hanging_order_ids: set[int] = set()
        self.hanging_orders_first_seen: dict[int, datetime] = {}
        self.reported_unconfirmed_order_ids: set[int] = set()

    def is_order_reported(self, order_id: int) -> bool:
        """Gibt an, ob die Order bereits gemeldet wurde."""
        return order_id in self.reported_order_ids

    def mark_order_reported(self, order_id: int) -> None:
        """Markiert die Order als gemeldet."""
        self.reported_order_ids.add(order_id)

    def is_group_reported(self, trade_group_id: str) -> bool:
        """Gibt an, ob die Trade-Gruppe bereits gemeldet wurde."""
        return trade_group_id in self.reported_trade_groups

    def mark_group_reported(self, trade_group_id: str) -> None:
        """Markiert die Trade-Gruppe als gemeldet."""
        self.reported_trade_groups.add(trade_group_id)

    def is_file_reported(self, file_name: str) -> bool:
        """Gibt an, ob die Fehlerdatei bereits gemeldet wurde."""
        return file_name in self.reported_error_files

    def mark_file_reported(self, file_name: str) -> None:
        """Markiert die Fehlerdatei als gemeldet."""
        self.reported_error_files.add(file_name)

    def is_hanging_order_reported(self, order_id: int) -> bool:
        """Gibt an, ob die hängende Order bereits gemeldet wurde."""
        return order_id in self.reported_hanging_order_ids

    def mark_hanging_order_reported(self, order_id: int) -> None:
        """Markiert die hängende Order als gemeldet."""
        self.reported_hanging_order_ids.add(order_id)

    def get_or_set_hanging_first_seen(
        self, order_id: int, seen_time: datetime
    ) -> datetime:
        """Gibt den Zeitpunkt des ersten Sichtens zurück oder registriert ihn."""
        if order_id not in self.hanging_orders_first_seen:
            self.hanging_orders_first_seen[order_id] = seen_time
        return self.hanging_orders_first_seen[order_id]

    def prune_hanging_orders(self, active_created_order_ids: set[int]) -> None:
        """Entfernt Orders, die nicht mehr im Status 'Created' verweilen."""
        self.hanging_orders_first_seen = {
            oid: dt
            for oid, dt in self.hanging_orders_first_seen.items()
            if oid in active_created_order_ids
        }
        self.reported_hanging_order_ids = {
            oid
            for oid in self.reported_hanging_order_ids
            if oid in active_created_order_ids
        }

    def is_unconfirmed_order_reported(self, order_id: int) -> bool:
        """Gibt an, ob die unbestätigte Order (perm_id=0) bereits gemeldet wurde."""
        return order_id in self.reported_unconfirmed_order_ids

    def mark_unconfirmed_order_reported(self, order_id: int) -> None:
        """Markiert die unbestätigte Order (perm_id=0) als gemeldet."""
        self.reported_unconfirmed_order_ids.add(order_id)

    def prune_unconfirmed_orders(self, active_unconfirmed_order_ids: set[int]) -> None:
        """Entfernt Orders, die inzwischen bestätigt oder abgeschlossen wurden."""
        self.reported_unconfirmed_order_ids = {
            oid
            for oid in self.reported_unconfirmed_order_ids
            if oid in active_unconfirmed_order_ids
        }


async def check_archived_error_files(
    archive_dir: Path,
    notifier: TelegramNotifier,
    state: AlertState,
) -> None:
    """Scannt das Archiv-Verzeichnis nach neuen .err-Dateien und alarmiert sofort.

    Args:
        archive_dir: Pfad zum Archiv-Verzeichnis.
        notifier: Der Telegram-Notifier-Dienst.
        state: Der AlertState-Zustand zur Vermeidung doppelter Meldungen.
    """
    if not archive_dir.exists() or not archive_dir.is_dir():
        return

    try:
        error_files = sorted(archive_dir.glob("*.err"))
        for error_file in error_files:
            file_name = error_file.name
            if not state.is_file_reported(file_name):
                logger.warning(
                    "Archived error file discovered by watcher",
                    file_name=file_name,
                )
                if await notifier.send_archived_error_alert(file_name):
                    state.mark_file_reported(file_name)
    except Exception as exception:
        logger.error(
            "Error scanning archived error files",
            archive_dir=str(archive_dir),
            error=str(exception),
        )


async def check_hanging_orders(
    db: aiosqlite.Connection,
    notifier: TelegramNotifier,
    state: AlertState,
    threshold_minutes: int = 10,
    current_time: datetime | None = None,
) -> None:
    """Scannt nach Orders im Status 'Created', die ungewöhnlich lange nicht verarbeitet wurden.

    Args:
        db: Die offene SQLite-Datenbankverbindung.
        notifier: Der Telegram-Notifier-Dienst.
        state: Der AlertState-Zustand.
        threshold_minutes: Schwellenwert in Minuten, ab wann eine Order als hängend gilt.
        current_time: Optionaler Referenzzeitpunkt für Tests.
    """
    if current_time is None:
        now = datetime.now(UTC)
    elif current_time.tzinfo is None:
        now = current_time.replace(tzinfo=UTC)
    else:
        now = current_time.astimezone(UTC)

    query = """
        SELECT order_id, trade_group_id, symbol
        FROM orders
        WHERE status = 'Created'
    """
    try:
        active_created_order_ids: set[int] = set()
        orders_to_alert: list[tuple[int, str, str]] = []

        async with db.execute(query) as cursor:
            async for row in cursor:
                order_id = int(row["order_id"])
                symbol = str(row["symbol"])
                trade_group_id = str(row["trade_group_id"])
                active_created_order_ids.add(order_id)

                first_seen = state.get_or_set_hanging_first_seen(order_id, now)
                duration_minutes = (now - first_seen).total_seconds() / 60.0

                if duration_minutes >= threshold_minutes:
                    if not state.is_hanging_order_reported(order_id):
                        orders_to_alert.append((order_id, trade_group_id, symbol))

        state.prune_hanging_orders(active_created_order_ids)

        for order_id, trade_group_id, symbol in orders_to_alert:
            logger.warning(
                "Hanging created order detected",
                order_id=order_id,
                trade_group_id=trade_group_id,
                symbol=symbol,
            )
            message = build_tree_message(
                title="HÄNGENDE ORDER (Status: Created)",
                context=symbol,
                emoji="⚠️",
                rows=[
                    ("Order-ID", f"<code>{order_id}</code>"),
                    ("Trade-Gruppe", f"<code>{trade_group_id}</code>"),
                    (
                        "Hinweis",
                        f"Order verweilt länger als {threshold_minutes} Minuten in 'Created'.",
                    ),
                ],
            )
            if await notifier.send_message(message):
                state.mark_hanging_order_reported(order_id)
    except Exception as exception:
        logger.error("Error during hanging orders check", error=str(exception))


async def check_unconfirmed_submitted_orders(
    db: aiosqlite.Connection,
    notifier: TelegramNotifier,
    state: AlertState,
    threshold_minutes: int = 5,
    current_time: datetime | None = None,
) -> None:
    """Prüft Mo-Fr rund um die Uhr auf 'Submitted'-Orders ohne IBKR-Bestätigung (perm_id=0/NULL)."""
    now_utc = (
        datetime.now(UTC)
        if current_time is None
        else (
            current_time.replace(tzinfo=UTC)
            if current_time.tzinfo is None
            else current_time.astimezone(UTC)
        )
    )
    if now_utc.weekday() >= 5:
        return

    threshold_delta = timedelta(minutes=threshold_minutes)
    active_unconfirmed_ids: set[int] = set()
    orders_to_alert: list[tuple[int, str, str, str, str]] = []

    try:
        query = """
            SELECT order_id, trade_group_id, symbol, bracket_role, order_type, transmitted_at
            FROM orders
            WHERE status = 'Submitted'
              AND (perm_id IS NULL OR perm_id = 0)
              AND transmitted_at IS NOT NULL
        """
        async with db.execute(query) as cursor:
            async for row in cursor:
                order_id = int(row["order_id"])
                active_unconfirmed_ids.add(order_id)
                transmitted_raw = row["transmitted_at"]
                if not transmitted_raw:
                    continue
                try:
                    transmitted_utc = datetime.fromisoformat(str(transmitted_raw))
                    if transmitted_utc.tzinfo is None:
                        transmitted_utc = transmitted_utc.replace(tzinfo=UTC)
                    else:
                        transmitted_utc = transmitted_utc.astimezone(UTC)
                except ValueError:
                    continue

                if (
                    now_utc - transmitted_utc >= threshold_delta
                    and not state.is_unconfirmed_order_reported(order_id)
                ):
                    orders_to_alert.append(
                        (
                            order_id,
                            str(row["trade_group_id"]),
                            str(row["symbol"]),
                            str(row["bracket_role"]),
                            str(row["order_type"]),
                        )
                    )

        state.prune_unconfirmed_orders(active_unconfirmed_ids)

        for (
            order_id,
            trade_group_id,
            symbol,
            bracket_role,
            order_type,
        ) in orders_to_alert:
            logger.warning(
                "Unconfirmed submitted order detected (perm_id=0/NULL)",
                order_id=order_id,
                trade_group_id=trade_group_id,
                symbol=symbol,
                threshold_minutes=threshold_minutes,
            )
            message = build_tree_message(
                title="UNBESTÄTIGTE ORDER (perm_id=0)",
                context=symbol,
                emoji="⚠️",
                rows=[
                    ("Order-ID", f"<code>{order_id}</code>"),
                    ("Typ / Rolle", f"<code>{order_type}</code> ({bracket_role})"),
                    ("Trade-Gruppe", f"<code>{trade_group_id}</code>"),
                    (
                        "Hinweis",
                        f"Order steht seit über {threshold_minutes} Min. auf 'Submitted' ohne IBKR-Bestätigung (perm_id=0). Bitte in TWS prüfen!",
                    ),
                ],
            )
            if await notifier.send_message(message):
                state.mark_unconfirmed_order_reported(order_id)
    except Exception as exception:
        logger.error(
            "Error during unconfirmed submitted orders check", error=str(exception)
        )


async def _fetch_submitted_orders(
    db: aiosqlite.Connection,
) -> list[aiosqlite.Row]:
    """Ruft alle Orders mit dem Status 'Submitted' aus der Datenbank ab."""
    query = """
        SELECT order_id, trade_group_id, symbol, order_type, transmitted_at
        FROM orders
        WHERE status = 'Submitted' AND order_type IN ('MKT', 'MOC')
    """
    async with db.execute(query) as cursor:
        rows = await cursor.fetchall()
        return list(rows)


async def _process_single_potential_dead_order(
    order_row: aiosqlite.Row,
    notifier: TelegramNotifier,
    alert_state: AlertState,
    session: DeadOrderMarketSession,
) -> None:
    """Überprüft eine einzelne Order auf Überschreiten des Timeouts und alarmiert ggf."""
    order_id = order_row["order_id"]
    trade_group_id = order_row["trade_group_id"]
    symbol = order_row["symbol"]
    order_type = order_row["order_type"]
    transmitted_at_string = order_row["transmitted_at"]

    if not transmitted_at_string:
        return

    try:
        transmitted_at_utc = datetime.strptime(
            transmitted_at_string, "%Y-%m-%d %H:%M:%S"
        ).replace(tzinfo=UTC)
    except ValueError as exception:
        logger.error(
            "Error parsing transmitted_at",
            order_id=order_id,
            value=transmitted_at_string,
            error=str(exception),
        )
        return

    transmitted_at_new_york = transmitted_at_utc.astimezone(session.new_york_timezone)

    if order_type == "MOC":
        # MOC-Orders werden erst ab Börsenschluss aktiv geschaltet.
        effective_activation_time = session.market_close_today
    elif transmitted_at_new_york < session.market_open_today:
        effective_activation_time = session.market_open_today
    else:
        effective_activation_time = transmitted_at_new_york

    if session.current_time_new_york < effective_activation_time:
        return

    active_duration = session.current_time_new_york - effective_activation_time
    threshold_duration = timedelta(minutes=session.threshold_minutes)

    if active_duration <= threshold_duration:
        return

    if alert_state.is_order_reported(order_id):
        return

    message_content = build_tree_message(
        title="DEAD ORDER",
        context=symbol,
        emoji="⚠️",
        rows=[
            ("Order-ID", f"<code>{order_id}</code>"),
            ("Typ", f"<code>{order_type}</code>"),
            (
                "Status",
                f"Keine Ausführung nach Timeout ({session.threshold_minutes} Min).",
            ),
        ],
    )
    logger.warning(
        "Dead order detected",
        order_id=order_id,
        trade_group_id=trade_group_id,
    )

    if await notifier.send_message(message_content):
        alert_state.mark_order_reported(order_id)
