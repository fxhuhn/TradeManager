# ruff: noqa: E402
"""
Haupt-Einstiegspunkt des IBKR Equities Trading Systems.

Initialisiert die Systemkomponenten (Konfiguration, Logging, Telegram-Notifier,
Datenbank-Integrität und Migrationen), stellt die Verbindung zur Trader Workstation (TWS)
von Interactive Brokers her, startet die Hintergrunddienste und steuert den graceful shutdown.
"""

import asyncio
import signal
import socket
import sys
from datetime import UTC, datetime
from pathlib import Path

import aiosqlite

# Sicherstellen, dass das Hauptverzeichnis im PYTHONPATH ist, wenn das Skript direkt gestartet wird
root_directory = str(Path(__file__).resolve().parent.parent)
if root_directory not in sys.path:
    sys.path.insert(0, root_directory)

import structlog
from ib_async import IB

from app.core.config import Config, load_config
from app.core.db import get_db, run_db_backup, run_migrations, verify_db_integrity
from app.core.logging_setup import TAG_RECONNECT, configure_logging
from app.core.market_hours import BERLIN_TIMEZONE
from app.services.alert_watcher import alert_watcher, order_status_sync_loop
from app.services.container_manager import (
    ContainerStatusReport,
    DockerContainerManager,
)
from app.services.flex_query.client import FlexQueryAuthError
from app.services.importer import csv_directory_watcher
from app.services.market_schedule import MarketScheduleService
from app.services.notifier import TelegramNotifier, build_tree_message
from app.services.telegram_bot import TelegramCommandListener
from app.trading.callbacks import TwsCallbacksManager
from app.trading.recovery import run_recovery
from app.trading.retry import handle_retriable_error
from app.trading.settlement import trigger_settlement
from app.trading.worker import execution_worker

# Logger konfigurieren vor jeglichem anderen Import
configure_logging()
logger = structlog.get_logger()

# System- und Reconnection-Konstanten
RECONNECT_DELAYS_SECONDS: tuple[float, ...] = (30.0, 60.0, 120.0, 240.0)
HOURLY_RECONNECT_DELAY_SECONDS: float = 3600.0
MAINTENANCE_PAUSE_SECONDS: float = 60.0
MAINTENANCE_WINDOW_WEEKDAY: int = (
    6  # 6 = Sonntag (datetime.weekday: Montag=0, Sonntag=6)
)
MAINTENANCE_WINDOW_HOUR: int = 12
MAINTENANCE_WINDOW_DURATION_MINUTES: int = 5
WAN_WATCHDOG_START_MINUTES: int = 6 * 60 + 30  # 06:30 Europe/Berlin
WAN_WATCHDOG_END_MINUTES: int = 22 * 60 + 30  # 22:30 Europe/Berlin


def should_escalate_wan_outage(
    disconnected_since: datetime | None,
    now_utc: datetime,
    threshold_seconds: float,
    last_alert_at: datetime | None,
    repeat_interval_seconds: float,
) -> bool:
    """Prüft seiteneffektfrei, ob ein anhaltender IBKR-WAN-Ausfall eskaliert werden soll.

    Aktiv ausschließlich an Handelstagen (Mo–Fr) zwischen 06:30 und 22:30 Europe/Berlin,
    um Fehlalarme während nächtlicher Resets (00:00–06:30) und Wochenendwartungen (Sa/So)
    zuverlässig auszuschließen.
    """
    if disconnected_since is None:
        return False

    now_normalized = (
        now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=UTC)
    )
    now_berlin = now_normalized.astimezone(BERLIN_TIMEZONE)
    if now_berlin.weekday() >= 5:
        return False

    minutes_of_day = now_berlin.hour * 60 + now_berlin.minute
    if not (WAN_WATCHDOG_START_MINUTES <= minutes_of_day <= WAN_WATCHDOG_END_MINUTES):
        return False

    since_normalized = (
        disconnected_since
        if disconnected_since.tzinfo is not None
        else disconnected_since.replace(tzinfo=UTC)
    )
    outage_duration_s = (now_normalized - since_normalized).total_seconds()
    if outage_duration_s < threshold_seconds:
        return False

    if last_alert_at is None:
        return True

    last_alert_normalized = (
        last_alert_at
        if last_alert_at.tzinfo is not None
        else last_alert_at.replace(tzinfo=UTC)
    )
    since_last_alert_s = (now_normalized - last_alert_normalized).total_seconds()
    return since_last_alert_s >= repeat_interval_seconds


def _format_container_status_display(
    is_available: bool,
    container_report: ContainerStatusReport | None,
) -> str:
    """Formatiert den Container-Status und Health-Zustand für Status-Reports.

    Args:
        is_available: Gibt an, ob der Docker-Socket gemountet und erreichbar ist.
        container_report: Optionaler Status-Report des Containers.

    Returns:
        str: Formatierter HTML-kompatibler Status-Text inklusive Emojis.
    """
    if not is_available:
        return "❌ Nicht gemountet"
    if container_report is None:
        return "❓ Unbekannt"
    if not container_report.exists:
        return f"❌ {container_report.status}"
    if container_report.health_status == "healthy":
        return f"🟢 healthy ({container_report.status})"
    if container_report.health_status == "unhealthy":
        return f"🚨 unhealthy ({container_report.status})"
    if container_report.health_status:
        return f"🟡 {container_report.health_status} ({container_report.status})"

    running_emoji = "🟢" if container_report.is_running else "⏹️"
    return f"{running_emoji} {container_report.status}"


class TradingSystemOrchestrator:
    """Orchestriert das Trading-System, verwaltet Ressourcen, Callbacks und Hintergrund-Tasks."""

    def __init__(
        self,
        root_directory_path: Path,
        database_path: Path,
        config: Config,
        notifier: TelegramNotifier,
        interactive_brokers: IB,
        queue: asyncio.Queue[str],
        container_manager: DockerContainerManager | None = None,
        telegram_bot: TelegramCommandListener | None = None,
    ) -> None:
        """Initialisiert den Orchestrator mit allen benötigten Abhängigkeiten.

        Args:
            root_directory_path: Absolute Pfad-Instanz des Root-Verzeichnisses.
            database_path: Absolute Pfad-Instanz zur SQLite-Datenbank.
            config: Die geladene Konfigurations-Instanz.
            notifier: Der Telegram-Notifier-Dienst.
            interactive_brokers: Die Interactive Brokers API-Clientinstanz.
            queue: Die asynchrone Queue für die Abarbeitung von Trade-Gruppen.
            container_manager: Optionaler Container-Manager für Docker-Health-Checks.
            telegram_bot: Optionaler Telegram-Bot-Listener für Befehle.
        """
        self.root_directory_path: Path = root_directory_path
        self.database_path: Path = database_path
        self.config: Config = config
        self.notifier: TelegramNotifier = notifier
        self.interactive_brokers: IB = interactive_brokers
        self.queue: asyncio.Queue[str] = queue
        self.is_reconnecting: bool = False
        self._reset_reconnect_requested: bool = False
        self.tasks: tuple[asyncio.Task[object], ...] = ()
        self.shutdown_event: asyncio.Event = asyncio.Event()
        self.callbacks_manager: TwsCallbacksManager | None = None
        self.reconnect_event: asyncio.Event = asyncio.Event()
        self._last_wan_outage_alert_at: datetime | None = None
        self.market_schedule_service: MarketScheduleService = MarketScheduleService(
            interactive_brokers=self.interactive_brokers,
            notifier=self.notifier,
        )

        self.container_manager: DockerContainerManager = (
            container_manager
            or DockerContainerManager(
                docker_socket_path=self.config.telegram.docker_socket_path
            )
        )
        self.telegram_bot: TelegramCommandListener = (
            telegram_bot
            or TelegramCommandListener(
                config=self.config,
                notifier=self.notifier,
                container_manager=self.container_manager,
                trigger_reconnect_callback=self.manual_reconnect_trigger,
                status_provider_callback=self.provide_status_report,
                flex_sync_callback=self.run_flex_sync_callback,
            )
        )

    async def manual_reconnect_trigger(self) -> None:
        """Triggert eine sofortige Wiederverbindung (z. B. nach manuellem Container-Neustart).

        Setzt den Reconnect-Status zurück, sodass die Wiederverbindungsversuche
        erneut bei Versuch 1 mit kurzen Intervallen beginnen.
        """
        logger.info(
            "Manual reconnect triggered (resetting reconnect loop to attempt 1)"
        )
        self._reset_reconnect_requested = True
        self.reconnect_event.set()
        if not self.is_reconnecting:
            asyncio.create_task(self.run_reconnect_callback())

    async def run_flex_sync_callback(self) -> str:
        """Führt eine manuelle oder geplante Flex-Query-Synchronisation aus."""
        if not self.config.flex_query.token or not self.config.flex_query.query_id:
            return "❌ IBKR Flex Token oder Query-ID ist in .env / config nicht hinterlegt."

        db = await self.create_database_connection()
        try:
            from app.services.flex_query.service import FlexReconciliationService

            service = FlexReconciliationService(
                db=db,
                config=self.config.flex_query,
                notifier=self.notifier,
                interactive_brokers_session=self.interactive_brokers,
            )
            report = await service.sync_and_reconcile()
            trades_info = ""
            if report.reconciled_trades_count > 0 or report.settled_trades_count > 0:
                trades_info = f"\n• {report.reconciled_trades_count} Fills abgeglichen ({report.settled_trades_count} Trades abgewickelt)"
            return (
                f"✅ Flex-Sync erfolgreich:\n"
                f"• {report.inserted_count} neue Buchungen ({report.skipped_duplicate_count} Duplikate)\n"
                f"• {report.allocated_to_trades_count} Trades zugeordnet ($ {report.total_trade_adjustments_base:,.2f})\n"
                f"• {report.account_level_count} Konto-Ausgaben ($ {report.total_account_expenses_base:,.2f})"
                f"{trades_info}"
            )
        finally:
            await db.close()

    async def provide_status_report(self) -> str:
        """Erstellt eine Statusübersicht für die Telegram-Antwort."""
        is_socket_connected = self.interactive_brokers.isConnected()
        socket_display = "✅ Verbunden" if is_socket_connected else "❌ Getrennt"

        is_broker_connected = (
            self.callbacks_manager.is_broker_connected
            if self.callbacks_manager is not None
            else is_socket_connected
        )
        if not is_socket_connected:
            broker_display = "❌ Getrennt (Socket offline)"
        elif is_broker_connected:
            broker_display = "✅ Verbunden"
        else:
            broker_display = "❌ Getrennt (IBKR offline / Reconnect nötig)"

        docker_socket_display = (
            "✅ Verfügbar"
            if self.container_manager.is_available()
            else "❌ Nicht gemountet"
        )
        queue_size = self.queue.qsize()

        container_report: ContainerStatusReport | None = None
        if self.container_manager.is_available():
            container_report = await self.container_manager.get_container_status(
                self.config.telegram.ibkr_container_name
            )
        container_status_display = _format_container_status_display(
            is_available=self.container_manager.is_available(),
            container_report=container_report,
        )

        open_orders_count = await self._query_open_orders_count()

        return build_tree_message(
            title="TradeManager Status",
            emoji="📊",
            rows=[
                ("TWS/Gateway-Socket", socket_display),
                ("Broker-Server (WAN)", broker_display),
                ("Queue Tasks", str(queue_size)),
                ("Offene DB-Orders", str(open_orders_count)),
                ("Docker Socket", docker_socket_display),
                (
                    "IBKR Container",
                    f"<code>{self.config.telegram.ibkr_container_name}</code> [{container_status_display}]",
                ),
                ("Reconnecting", "Ja" if self.is_reconnecting else "Nein"),
            ],
        )

    async def _query_open_orders_count(self) -> int:
        """Ermittelt sicher die Anzahl offener Orders in der Datenbank."""
        query = (
            "SELECT COUNT(*) FROM orders "
            "WHERE status IN ('Created', 'Submitted', 'PreSubmitted')"
        )
        try:
            database_connection = await self.create_database_connection()
            try:
                async with database_connection.execute(query) as cursor:
                    row = await cursor.fetchone()
                    return int(row[0]) if row else 0
            finally:
                await database_connection.close()
        except Exception as query_error:
            logger.warning(
                "Failed to count open orders for status report",
                error=str(query_error),
            )
            return 0

    async def create_database_connection(self) -> aiosqlite.Connection:
        """Erstellt eine neue type-safe Verbindung zur Datenbank.

        Returns:
            aiosqlite.Connection: Eine geöffnete und konfigurierte Datenbankverbindung.
        """
        return await get_db(
            self.database_path, timeout_seconds=self.config.app.database_timeout_s
        )

    async def trigger_settlement_callback(
        self, trade_group_id: str, account_id: str
    ) -> None:
        """Callback für das Abwickeln (Settlement) von geschlossenen Trades.

        Args:
            trade_group_id: Eindeutige Kennung der Trade-Gruppe.
            account_id: Eindeutige Kontokennung bei Interactive Brokers.
        """
        await trigger_settlement(
            self.create_database_connection, trade_group_id, account_id, self.notifier
        )
        await self.update_account_metrics_callback(account_id)

    async def update_account_metrics_callback(self, account_id: str = "") -> None:
        """Aktualisiert die Kontokennzahlen von IBKR und persistiert sie in der Datenbank.

        Args:
            account_id: Optionale spezifische Kontonummer.
        """
        from app.services.account_metrics import sync_and_save_account_metrics
        from app.services.importer import resolve_account_id

        target_account = account_id
        resolved_account = resolve_account_id(self.interactive_brokers, target_account)
        if not resolved_account:
            return

        database_connection = await self.create_database_connection()
        try:
            await sync_and_save_account_metrics(
                self.interactive_brokers, resolved_account, database_connection
            )
        except Exception as exception:
            logger.warning(
                "Error updating account metrics in callback",
                error=str(exception),
            )
        finally:
            await database_connection.close()

    async def handle_retriable_error_callback(self, order_id: int) -> None:
        """Callback für die Handhabung transienter/wiederholbarer Orderfehler.

        Args:
            order_id: Die eindeutige numerische ID der fehlgeschlagenen Order.
        """
        await handle_retriable_error(
            self.create_database_connection,
            order_id,
            self.queue,
            self.notifier,
            self.config,
        )

    def _is_broker_connected(self) -> bool:
        """Gibt an, ob die Broker-WAN-Verbindung aktiv ist."""
        if self.callbacks_manager is not None:
            return self.callbacks_manager.is_broker_connected
        return bool(self.interactive_brokers.isConnected())

    async def run_recovery_callback(self) -> None:
        """Führt eine Synchronisations- und Recovery-Phase aus.

        Gleicht offene Orders und Positionen zwischen der Datenbank und der TWS ab.
        """
        if not self.interactive_brokers.isConnected():
            logger.warning("Recovery skipped: IB is not connected")
            return

        if not self._is_broker_connected():
            logger.warning(
                "Recovery skipped: Broker WAN connection is inactive (Error 1100/2110)"
            )
            return

        database_connection_instance = await self.create_database_connection()
        try:
            await run_recovery(
                database_connection_instance,
                self.interactive_brokers,
                self.queue,
                self.notifier,
                self.trigger_settlement_callback,
                self.config,
                is_broker_connected=self._is_broker_connected,
            )
        finally:
            await database_connection_instance.close()

    async def run_reconnect_callback(self) -> None:
        """Wrapper für die Wiederverbindungsschleife bei Verbindungsverlust.

        Sorgt dafür, dass nicht mehrere Wiederverbindungsversuche gleichzeitig laufen.
        """
        if self.is_reconnecting:
            logger.warning("Reconnection loop is already running. Skipping trigger.")
            return
        self.is_reconnecting = True
        try:
            await self._execute_reconnect_loop()
        finally:
            self.is_reconnecting = False
            self._reset_reconnect_requested = False

    def start_background_tasks(self) -> None:
        """Startet alle asynchronen Hintergrunddienste und speichert deren Tasks."""
        importer_task = asyncio.create_task(
            csv_directory_watcher(
                db_factory=self.create_database_connection,
                interactive_brokers=self.interactive_brokers,
                directory_path=self.root_directory_path / "data" / "orders",
                queue=self.queue,
                notifier=self.notifier,
                config=self.config,
                interval_seconds=self.config.app.csv_watcher_interval_s,
            )
        )

        worker_task = asyncio.create_task(
            execution_worker(
                self.create_database_connection,
                self.interactive_brokers,
                self.queue,
                self.notifier,
                self.config,
                is_broker_connected=self._is_broker_connected,
                broker_connected_event=(
                    self.callbacks_manager.broker_connected_event
                    if self.callbacks_manager is not None
                    else None
                ),
                market_schedule_service=self.market_schedule_service,
            )
        )

        watcher_task = asyncio.create_task(
            alert_watcher(
                db_factory=self.create_database_connection,
                notifier=self.notifier,
                config=self.config,
                interval_seconds=self.config.app.alert_watcher_interval_s,
                dead_order_threshold_minutes=self.config.app.dead_order_threshold_minutes,
                max_slippage_percentage=self.config.app.max_slippage_pct,
                archive_dir=self.root_directory_path / "data" / "orders" / "archive",
                market_schedule_service=self.market_schedule_service,
            )
        )

        sync_task = asyncio.create_task(
            order_status_sync_loop(
                db_factory=self.create_database_connection,
                interactive_brokers=self.interactive_brokers,
                queue=self.queue,
                notifier=self.notifier,
                trigger_settlement_callback=self.trigger_settlement_callback,
                config=self.config,
                interval_seconds=self.config.app.order_sync_interval_s,
                is_broker_connected=self._is_broker_connected,
            )
        )

        heartbeat_task = asyncio.create_task(self.heartbeat_loop())
        backup_task = asyncio.create_task(self.database_backup_loop())
        bot_task = asyncio.create_task(self.telegram_bot.start_polling())
        flex_task = asyncio.create_task(self.flex_query_sync_loop())

        self.tasks = (
            importer_task,
            worker_task,
            watcher_task,
            sync_task,
            heartbeat_task,
            backup_task,
            bot_task,
            flex_task,
        )

    async def graceful_shutdown(self) -> None:
        """Führt eine geordnete Shutdown-Sequenz des gesamten Systems aus."""
        logger.info("Beginning shutdown sequence...")
        self.telegram_bot.stop()
        await self.notifier.send_system_status(
            title="System Shutdown initiiert", emoji="⚠️", system="TradeManager"
        )

        logger.info("Cancelling background tasks...")
        for task in self.tasks:
            task.cancel()

        try:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        except Exception as exception:
            logger.debug("Error cancelling tasks", error=str(exception))

        logger.info("Waiting for all queue tasks to complete (queue.join)...")
        try:
            await asyncio.wait_for(
                self.queue.join(), timeout=self.config.app.shutdown_join_timeout_s
            )
            logger.info("Queue successfully cleared")
        except TimeoutError:
            logger.warning("Timeout waiting for queue to clear. Continuing.")

        if self.interactive_brokers.isConnected():
            logger.info("Disconnecting API connection to TWS...")
            self.interactive_brokers.disconnect()
            logger.info("Connection disconnected")

        logger.info("Shutdown sequence completed successfully.")
        await self.notifier.send_system_status(
            title="System geordnet heruntergefahren", emoji="🛑", system="TradeManager"
        )

    async def _wait_reconnect_interval(self, current_delay: float) -> None:
        """Wartet auf das Intervall oder bricht bei externem Reconnect-Event sofort ab."""
        try:
            await asyncio.wait_for(self.reconnect_event.wait(), timeout=current_delay)
            self.reconnect_event.clear()
            logger.info(
                "Reconnect loop awakened by external event (e.g. Telegram restart)"
            )
        except TimeoutError:
            pass

    async def _execute_reconnect_loop(self) -> None:
        """Führt die Wiederverbindungsschleife mit steigenden Intervallen aus."""
        logger.info(f"{TAG_RECONNECT} Starting automatic reconnection...")
        attempt = 1
        max_attempts = self.config.tws.reconnect_max_attempts
        unhealthy_alert_sent = False

        while True:
            if self._reset_reconnect_requested:
                logger.info(
                    "Resetting reconnect loop state to attempt 1 after restart trigger"
                )
                attempt = 1
                unhealthy_alert_sent = False
                self._reset_reconnect_requested = False

            current_delay = self._resolve_reconnect_delay(attempt, max_attempts)
            logger.info(
                "Waiting before reconnection attempt",
                attempt=attempt,
                delay_seconds=current_delay,
            )
            await self._wait_reconnect_interval(current_delay)

            if self._reset_reconnect_requested:
                logger.info(
                    "Resetting reconnect loop state to attempt 1 after restart trigger"
                )
                attempt = 1
                unhealthy_alert_sent = False
                self._reset_reconnect_requested = False

            if self.interactive_brokers.isConnected():
                logger.info("Already connected. Ending reconnect loop.")
                return

            if await self._attempt_single_reconnect(attempt):
                await self._handle_successful_reconnection()
                return

            unhealthy_alert_sent = await self._check_and_alert_unhealthy_container(
                attempt=attempt,
                unhealthy_alert_sent=unhealthy_alert_sent,
            )

            if attempt == max_attempts and not unhealthy_alert_sent:
                await self._alert_reconnect_exhausted(max_attempts)

            attempt += 1

    def _resolve_reconnect_delay(self, attempt: int, max_attempts: int) -> float:
        """Bestimmt das Warteintervall abhängig vom aktuellen Verbindungsversuch."""
        if attempt > max_attempts:
            return HOURLY_RECONNECT_DELAY_SECONDS
        return RECONNECT_DELAYS_SECONDS[
            min(attempt - 1, len(RECONNECT_DELAYS_SECONDS) - 1)
        ]

    async def _handle_successful_reconnection(self) -> None:
        """Behandelt erfolgreichen Wiederaufbau der Gateway-Verbindung."""
        logger.info("Reconnection successfully established!")
        if self.callbacks_manager is not None:
            self.callbacks_manager.on_connected()
        await self.notifier.send_system_status(
            title="WIEDERVERBUNDEN", emoji="✅", system="IBKR Gateway"
        )
        self.interactive_brokers.reqAutoOpenOrders(True)
        logger.info("Triggering recovery run after reconnection...")
        await self.market_schedule_service.warmup_today()
        await self.run_recovery_callback()
        await self.update_account_metrics_callback()

    async def _check_and_alert_unhealthy_container(
        self, attempt: int, unhealthy_alert_sent: bool
    ) -> bool:
        """Prüft den Container-Status und sendet bei Stopp/Unhealthy sofort einen Alarm."""
        if unhealthy_alert_sent or not self.container_manager.is_available():
            return unhealthy_alert_sent

        container_status = await self.container_manager.get_container_status(
            self.config.telegram.ibkr_container_name
        )
        if not container_status.exists:
            return unhealthy_alert_sent

        if (
            container_status.health_status == "unhealthy"
            or not container_status.is_running
        ):
            status_reason = container_status.health_status or container_status.status
            logger.warning(
                "IBKR container is unhealthy/stopped during reconnect loop. Fast-triggering alert.",
                status=container_status.status,
                health=container_status.health_status,
                attempt=attempt,
            )
            await self.notifier.send_interactive_reconnect_alert(
                title=f"IBKR GATEWAY {status_reason.upper()}",
                container_name=self.config.telegram.ibkr_container_name,
            )
            return True

        return unhealthy_alert_sent

    async def _alert_reconnect_exhausted(self, max_attempts: int) -> None:
        """Sendet einen Notfallalarm, wenn alle regulären Versuche fehlschlugen."""
        logger.error(
            "Reconnection failed after %d attempts. Switching to hourly retry mode.",
            max_attempts,
        )
        await self.notifier.send_interactive_reconnect_alert(
            title=f"WIEDERVERBINDUNG FEHLGESCHLAGEN ({max_attempts} Versuche)",
            container_name=self.config.telegram.ibkr_container_name,
        )

    async def _attempt_single_reconnect(self, attempt: int) -> bool:
        """Führt einen einzelnen Verbindungsversuch zur TWS durch.

        Args:
            attempt: Die Nummer des aktuellen Versuchs.

        Returns:
            bool: True, falls die Verbindung erfolgreich aufgebaut wurde, sonst False.
        """
        logger.info(
            "Attempting reconnection",
            attempt=attempt,
            host=self.config.tws.host,
            port=self.config.tws.port,
        )
        try:
            await asyncio.wait_for(
                self.interactive_brokers.connectAsync(
                    self.config.tws.host,
                    self.config.tws.port,
                    clientId=self.config.tws.client_id,
                ),
                timeout=self.config.tws.connection_timeout_s,
            )
            _enable_socket_keepalive(self.interactive_brokers)
            return True
        except Exception as exception:
            logger.warning(
                "Reconnection attempt failed",
                attempt=attempt,
                error=str(exception),
            )
            return False

    async def heartbeat_loop(self) -> None:
        """Sendet periodisch einen Ping (reqCurrentTime) an das Gateway.

        Überprüft die Verbindung auf Ausfälle und führt Reconnects herbei.

        Raises:
            asyncio.CancelledError: Falls die Schleife vom System abgebrochen wird.
        """
        logger.info(
            "Starting application-level Heartbeat Keep-Alive",
            interval_seconds=self.config.tws.heartbeat_interval_s,
            timeout_seconds=self.config.tws.heartbeat_timeout_s,
        )

        while True:
            try:
                await self._execute_heartbeat_cycle()
            except asyncio.CancelledError:
                logger.info("Heartbeat loop was cancelled.")
                raise
            except Exception as exception:
                logger.error("Error in heartbeat loop", error=str(exception))

            await asyncio.sleep(self.config.tws.heartbeat_interval_s)

    async def database_backup_loop(self) -> None:
        """Führt periodisch Backups der SQLite-Datenbank aus.

        Raises:
            asyncio.CancelledError: Falls die Schleife abgebrochen wird.
        """
        logger.info(
            "Starting Database Backup background service",
            interval_seconds=self.config.app.db_backup_interval_s,
        )
        while True:
            try:
                await run_db_backup(self.database_path)
            except asyncio.CancelledError:
                logger.info("Database backup loop was cancelled.")
                raise
            except Exception as exception:
                logger.error(
                    "Unexpected error in database backup loop",
                    error=str(exception),
                )

            await asyncio.sleep(self.config.app.db_backup_interval_s)

    def _sanitize_flex_error(self, error: Exception) -> str:
        """Entfernt sensible Tokens aus Flex-Query-Fehlermeldungen."""
        message = str(error)
        if self.config.flex_query.token:
            message = message.replace(self.config.flex_query.token, "***REDACTED***")
        if self.config.telegram.bot_token:
            message = message.replace(self.config.telegram.bot_token, "***REDACTED***")
        return message

    async def _notify_flex_sync_error(
        self,
        error_message: str,
        *,
        is_auth_error: bool,
    ) -> None:
        """Sendet sicher einen Telegram-Alert bei fehlgeschlagenem Flex-Query-Sync."""
        if not self.notifier.is_active:
            return
        try:
            await self.notifier.send_flex_sync_error(
                error_message=error_message,
                is_auth_error=is_auth_error,
            )
        except Exception as notify_error:
            logger.warning(
                "Failed to send Flex Query error alert via Telegram",
                error=str(notify_error),
            )

    async def flex_query_sync_loop(self) -> None:
        """Periodische Hintergrundaufgabe zum automatischen Abruf des Flex Query Statements.

        Prüft periodisch, ob die aktuelle UTC-Zeit mit der konfigurierten sync_time_utc
        übereinstimmt und für den heutigen Tag noch kein Sync durchgeführt wurde.
        """
        if not self.config.flex_query.enabled:
            logger.info("Flex Query sync loop disabled in configuration")
            return

        logger.info(
            "Starting Flex Query background sync loop",
            scheduled_time_utc=self.config.flex_query.sync_time_utc,
        )

        last_synced_date = ""
        last_alerted_date = ""

        while not self.shutdown_event.is_set():
            today_str = datetime.now(UTC).strftime("%Y-%m-%d")
            try:
                now_utc = datetime.now(UTC)
                today_str = now_utc.strftime("%Y-%m-%d")
                current_hm = now_utc.strftime("%H:%M")

                if (
                    current_hm >= self.config.flex_query.sync_time_utc
                    and last_synced_date != today_str
                ):
                    logger.info(
                        "Triggering scheduled Flex Query sync for %s", today_str
                    )
                    await self.run_flex_sync_callback()
                    last_synced_date = today_str

                await asyncio.sleep(60.0)
            except asyncio.CancelledError:
                logger.info("Flex Query sync loop cancelled.")
                break
            except FlexQueryAuthError as auth_error:
                sanitized_error = self._sanitize_flex_error(auth_error)
                logger.error(
                    "Flex Query authentication failed (expired or invalid token)",
                    error=sanitized_error,
                )
                if last_alerted_date != today_str:
                    await self._notify_flex_sync_error(
                        sanitized_error, is_auth_error=True
                    )
                    last_alerted_date = today_str
                last_synced_date = today_str
                await asyncio.sleep(300.0)
            except Exception as loop_error:
                sanitized_error = self._sanitize_flex_error(loop_error)
                logger.error("Error in Flex Query sync loop: %s", sanitized_error)
                if last_alerted_date != today_str:
                    await self._notify_flex_sync_error(
                        sanitized_error, is_auth_error=False
                    )
                    last_alerted_date = today_str
                await asyncio.sleep(300.0)

    async def _execute_heartbeat_cycle(self) -> None:
        """Führt eine einzelne Ausführung des Heartbeat-Pings aus."""
        if self._is_inside_maintenance_window():
            logger.info(
                f"Inside weekly restart window (Sunday {MAINTENANCE_WINDOW_HOUR}:00-{MAINTENANCE_WINDOW_HOUR}:0{MAINTENANCE_WINDOW_DURATION_MINUTES}). Pausing heartbeat."
            )
            await asyncio.sleep(MAINTENANCE_PAUSE_SECONDS)
            return

        if not self.interactive_brokers.isConnected():
            logger.debug("Heartbeat skipped: IB is not connected")
            return

        await self._send_ping_and_handle_timeout()
        await self._check_wan_outage_escalation()

    async def _check_wan_outage_escalation(self) -> None:
        """Eskaliert anhaltende Broker-WAN-Ausfälle (Error 1100/2110) im Handelsfenster."""
        if self.callbacks_manager is None:
            return

        if self.callbacks_manager.is_broker_connected:
            self._last_wan_outage_alert_at = None
            return

        now_utc = datetime.now(UTC)
        disconnected_since = self.callbacks_manager.broker_disconnected_since
        if not should_escalate_wan_outage(
            disconnected_since=disconnected_since,
            now_utc=now_utc,
            threshold_seconds=float(self.config.tws.wan_outage_alert_threshold_s),
            last_alert_at=self._last_wan_outage_alert_at,
            repeat_interval_seconds=float(self.config.tws.wan_outage_repeat_alert_s),
        ):
            return

        outage_minutes = (
            int((now_utc - disconnected_since).total_seconds() // 60)
            if disconnected_since is not None
            else 0
        )
        logger.error(
            "Broker WAN outage exceeded threshold during trading window. Sending interactive restart alert.",
            outage_minutes=outage_minutes,
            threshold_seconds=self.config.tws.wan_outage_alert_threshold_s,
        )
        self._last_wan_outage_alert_at = now_utc
        await self.notifier.send_interactive_reconnect_alert(
            title=f"IBKR BROKER WAN-AUSFALL ({outage_minutes} Min.)",
            container_name=self.config.telegram.ibkr_container_name,
        )

    def _is_inside_maintenance_window(self) -> bool:
        """Prüft, ob die aktuelle Uhrzeit im wöchentlichen Restart-Fenster (Sonntag 12:00) liegt.

        Returns:
            bool: True, falls im Wartungsfenster, andernfalls False.
        """
        from datetime import datetime

        now = datetime.now()
        is_weekday_matching = now.weekday() == MAINTENANCE_WINDOW_WEEKDAY
        is_hour_matching = now.hour == MAINTENANCE_WINDOW_HOUR
        is_minute_matching = 0 <= now.minute < MAINTENANCE_WINDOW_DURATION_MINUTES
        return is_weekday_matching and is_hour_matching and is_minute_matching

    async def _send_ping_and_handle_timeout(self) -> None:
        """Sendet einen reqCurrentTime Ping und trennt bei Timeout die Verbindung."""
        try:
            await asyncio.wait_for(
                self.interactive_brokers.reqCurrentTimeAsync(),
                timeout=self.config.tws.heartbeat_timeout_s,
            )
            logger.debug("Heartbeat ping successful")
        except TimeoutError:
            logger.error(
                "Heartbeat timeout. API connection stalled. Triggering disconnect.",
                timeout_seconds=self.config.tws.heartbeat_timeout_s,
            )
            self.interactive_brokers.disconnect()
            health_suffix = ""
            if self.container_manager.is_available():
                try:
                    status_report = await self.container_manager.get_container_status(
                        self.config.telegram.ibkr_container_name
                    )
                    if status_report.exists and status_report.health_status:
                        health_suffix = (
                            f" (Container-Status: <b>{status_report.health_status}</b>)"
                        )
                except Exception as container_error:
                    logger.warning(
                        "Failed to inspect container status during heartbeat timeout",
                        error=str(container_error),
                    )
            timeout_msg = build_tree_message(
                title="HEARTBEAT TIMEOUT",
                context="TWS API",
                emoji="⚠️",
                rows=[
                    ("Status", f"API reagiert nicht{health_suffix}"),
                    ("Aktion", "Verbindung getrennt, Reconnect wird erzwungen."),
                ],
            )
            try:
                await self.notifier.send_message(timeout_msg)
            except Exception as notify_error:
                logger.warning(
                    "Failed to send heartbeat timeout message",
                    error=str(notify_error),
                )
        except Exception as exception:
            logger.warning("Error during heartbeat ping", error=str(exception))


async def main() -> None:
    """Zentraler Orchestrierungs- und Lebenszyklus-Einstiegspunkt des Systems."""
    logger.info("Starting IBKR Equities Trading System (Release 1)")

    # 1. Konfiguration laden & Logging konfigurieren
    root_directory_path = Path(__file__).resolve().parent.parent
    config = _initialize_config_and_logging(root_directory_path)

    # 2. Telegram Notifier initialisieren
    notifier = TelegramNotifier(config)
    await notifier.send_system_status(
        title="Trading System startet", emoji="🚀", system="TradeManager"
    )

    # 3. Datenbank-Integrity Check & Schema-Migrationen
    database_path = await _verify_database_integrity(root_directory_path, notifier)
    interactive_brokers = IB()
    await _run_database_migrations(
        root_directory_path, database_path, interactive_brokers
    )

    # 4. Orchestrator initialisieren und Hintergrunddienste starten
    orchestrator = await _initialize_and_start_orchestrator(
        root_directory_path=root_directory_path,
        database_path=database_path,
        config=config,
        notifier=notifier,
        interactive_brokers=interactive_brokers,
    )

    # 5. Graceful Shutdown Event registrieren
    _setup_graceful_shutdown(orchestrator)

    # 6. Verbindung zu TWS aufbauen (mit optionaler Docker-Health-Prüfung)
    initial_container_manager = DockerContainerManager(
        docker_socket_path=config.telegram.docker_socket_path
    )
    is_connected = await connect_to_tws(
        interactive_brokers,
        config,
        container_manager=initial_container_manager,
        notifier=notifier,
    )

    if is_connected:
        interactive_brokers.reqAutoOpenOrders(True)
        await orchestrator.market_schedule_service.warmup_today()
        await orchestrator.run_recovery_callback()
        await orchestrator.update_account_metrics_callback()
    else:
        logger.warning(
            "Initial TWS connection failed. Starting background reconnect loop."
        )
        asyncio.create_task(orchestrator.run_reconnect_callback())

    # Auf Beendigungssignal warten
    await orchestrator.shutdown_event.wait()

    # 7. Graceful Shutdown Sequenz ausführen
    await orchestrator.graceful_shutdown()


async def _initialize_and_start_orchestrator(
    root_directory_path: Path,
    database_path: Path,
    config: Config,
    notifier: TelegramNotifier,
    interactive_brokers: IB,
) -> TradingSystemOrchestrator:
    """Instanziiert den Orchestrator und startet alle Hintergrunddienste und Callbacks.

    Args:
        root_directory_path: Pfad zum Hauptverzeichnis der Anwendung.
        database_path: Pfad zur SQL-Datenbankdatei.
        config: Die Systemkonfiguration.
        notifier: Telegram Notifier Dienst.
        interactive_brokers: TWS Client-API-Verbindung.

    Returns:
        TradingSystemOrchestrator: Die initialisierte und gestartete Orchestrator-Instanz.
    """
    queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1000)
    orchestrator = TradingSystemOrchestrator(
        root_directory_path=root_directory_path,
        database_path=database_path,
        config=config,
        notifier=notifier,
        interactive_brokers=interactive_brokers,
        queue=queue,
    )
    _register_callbacks(orchestrator, interactive_brokers, notifier, config)
    orchestrator.start_background_tasks()
    return orchestrator


async def _run_database_migrations(
    root_directory_path: Path,
    database_path: Path,
    interactive_brokers: IB | None = None,
) -> None:
    """Führt die Datenbankschemas-Migrationen aus."""
    database_connection_instance = await get_db(database_path)
    try:
        migrations_directory = root_directory_path / "migrations"
        await run_migrations(database_connection_instance, migrations_directory)
    except Exception as exception:
        logger.critical("Error executing database migrations", error=str(exception))
        if interactive_brokers and hasattr(interactive_brokers, "disconnect"):
            interactive_brokers.disconnect()
        sys.exit(1)
    finally:
        await database_connection_instance.close()


def _register_callbacks(
    orchestrator: TradingSystemOrchestrator,
    interactive_brokers: IB,
    notifier: TelegramNotifier,
    config: Config,
) -> None:
    """Registriert alle TWS Callbacks."""
    orchestrator.callbacks_manager = TwsCallbacksManager(
        db_factory=orchestrator.create_database_connection,
        interactive_brokers=interactive_brokers,
        notifier=notifier,
        config=config,
        trigger_settlement_callback=orchestrator.trigger_settlement_callback,
        handle_retriable_error_callback=orchestrator.handle_retriable_error_callback,
        run_recovery_callback=orchestrator.run_recovery_callback,
        run_reconnect_callback=orchestrator.run_reconnect_callback,
        update_account_metrics_callback=orchestrator.update_account_metrics_callback,
        market_schedule_service=orchestrator.market_schedule_service,
    )
    orchestrator.callbacks_manager.register_all()


def _setup_graceful_shutdown(orchestrator: TradingSystemOrchestrator) -> None:
    """Registriert Signal-Handler für ein sauberes Herunterfahren."""
    loop = asyncio.get_running_loop()

    def signal_handler() -> None:
        logger.info("Signal received. Starting graceful shutdown...")
        orchestrator.shutdown_event.set()

    for signal_type in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_type, signal_handler)
        except NotImplementedError:
            pass


async def connect_to_tws(
    interactive_brokers: IB,
    config: Config,
    container_manager: DockerContainerManager | None = None,
    notifier: TelegramNotifier | None = None,
) -> bool:
    """Verbindung zu TWS mit exponentiellem Backoff aufbauen.

    Nutzt die reconnect_initial_delay_s Parameter aus der Config und prüft optional
    die Container-Health über den Docker-Socket bei Verbindungsfehlern.

    Args:
        interactive_brokers: Die Interactive Brokers API-Clientinstanz.
        config: Die geladene Konfigurations-Instanz.
        container_manager: Optionaler DockerContainerManager zur Health-Prüfung.
        notifier: Optionaler TelegramNotifier für Warnungen bei Fehlern.

    Returns:
        bool: True, falls die Verbindung erfolgreich aufgebaut wurde, sonst False.
    """
    delay = config.tws.reconnect_initial_delay_s
    max_attempts = config.tws.reconnect_max_attempts
    container_alert_sent = False

    for attempt in range(1, max_attempts + 1):
        if await _attempt_connection(interactive_brokers, config, attempt):
            return True

        if attempt == max_attempts:
            break

        container_alert_sent = await _check_container_on_initial_connect_failure(
            container_manager=container_manager,
            notifier=notifier,
            config=config,
            attempt=attempt,
            alert_already_sent=container_alert_sent,
        )

        logger.info("Waiting before retry connection attempt", delay_seconds=delay)
        await asyncio.sleep(delay)
        delay = min(delay * 2.0, config.tws.reconnect_max_delay_s)

    logger.warning(
        f"Connection to TWS impossible after {max_attempts} attempts. Entering background reconnection mode."
    )
    if notifier and not container_alert_sent:
        failed_msg = build_tree_message(
            title="INITIALER VERBINDUNGSAUFBAU FEHLGESCHLAGEN",
            emoji="🚨",
            rows=[
                ("Host", f"<code>{config.tws.host}:{config.tws.port}</code>"),
                ("Versuche", str(max_attempts)),
                (
                    "Status",
                    "Keine Verbindung zu TWS. Wechsel in Hintergrund-Wiederverbindung.",
                ),
            ],
        )
        await notifier.send_message(failed_msg)
    return False


async def _check_container_on_initial_connect_failure(
    container_manager: DockerContainerManager | None,
    notifier: TelegramNotifier | None,
    config: Config,
    attempt: int,
    alert_already_sent: bool,
) -> bool:
    """Prüft Docker-Container bei initialem Verbindungsfehler und warnt bei Ausfall."""
    if (
        not container_manager
        or not container_manager.is_available()
        or alert_already_sent
    ):
        return alert_already_sent

    container_status = await container_manager.get_container_status(
        config.telegram.ibkr_container_name
    )
    if container_status.exists and (
        container_status.health_status == "unhealthy" or not container_status.is_running
    ):
        status_text = container_status.health_status or container_status.status
        logger.warning(
            "IBKR container is unhealthy or stopped during initial connect",
            status=container_status.status,
            health=container_status.health_status,
            attempt=attempt,
        )
        if notifier:
            gateway_msg = build_tree_message(
                title=f"GATEWAY {status_text.upper()}",
                system="IBKR",
                emoji="🚨",
                context=config.telegram.ibkr_container_name,
                rows=[
                    ("Status", f"<code>{status_text}</code>"),
                    ("Aktion", "Bitte Gateway neu starten oder 2FA bestätigen."),
                ],
            )
            await notifier.send_message(gateway_msg)
        return True

    return alert_already_sent


async def _attempt_connection(
    interactive_brokers: IB, config: Config, attempt: int
) -> bool:
    """Führt einen einzelnen Verbindungsversuch zur TWS durch."""
    logger.info(
        "TWS connection establishment started",
        attempt=attempt,
        host=config.tws.host,
        port=config.tws.port,
        client_id=config.tws.client_id,
    )
    try:
        await asyncio.wait_for(
            interactive_brokers.connectAsync(
                config.tws.host, config.tws.port, clientId=config.tws.client_id
            ),
            timeout=config.tws.connection_timeout_s,
        )
        logger.info("Successfully connected to TWS platform")
        _enable_socket_keepalive(interactive_brokers)
        return True
    except Exception as exception:
        logger.warning("Connection failed", attempt=attempt, error=str(exception))
        return False


def _initialize_config_and_logging(root_directory_path: Path) -> Config:
    """Lädt die Konfiguration und re-konfiguriert das Logging."""
    try:
        config = load_config(root_directory_path)

        # Sicherstellen, dass das orders-Verzeichnis existiert
        orders_directory = root_directory_path / "data" / "orders"
        orders_directory.mkdir(parents=True, exist_ok=True)

        configure_logging(
            log_file_path=root_directory_path / config.app.log_file_path,
            backup_count=config.app.log_rotation_backup_count,
        )
        logger.info("Configuration successfully loaded and logging re-configured")
        return config
    except Exception as exception:
        logger.critical("Severe error loading configuration", error=str(exception))
        sys.exit(1)


async def _verify_database_integrity(
    root_directory_path: Path, notifier: TelegramNotifier
) -> Path:
    """Führt eine Integritätsprüfung der SQL-Datenbank durch."""
    database_path = root_directory_path / "data" / "trading.db"
    is_db_ok = await verify_db_integrity(database_path)
    if not is_db_ok:
        logger.critical("DB integrity check failed. Terminating for safety.")
        await notifier.send_system_status(
            title="DB-INTEGRITÄTSPRÜFUNG FEHLGESCHLAGEN",
            emoji="🚨",
            system="TradeManager",
            details="Kritischer Fehler! Anwendung wird zur Sicherheit beendet.",
        )
        sys.exit(1)
    return database_path


def _enable_socket_keepalive(interactive_brokers: IB) -> None:
    """Aktiviert TCP-Keep-Alive auf dem TWS-Verbindungs-Socket zur Vermeidung von Timeouts."""
    if not interactive_brokers.isConnected():
        return

    try:
        transport = getattr(
            getattr(interactive_brokers.client, "conn", None), "transport", None
        )
        if transport is None:
            return
        socket_object = transport.get_extra_info("socket")
        if not socket_object:
            return

        socket_object.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        tcp_keepidle = getattr(socket, "TCP_KEEPALIVE", None) or getattr(
            socket, "TCP_KEEPIDLE", None
        )
        if tcp_keepidle is not None:
            socket_object.setsockopt(socket.IPPROTO_TCP, tcp_keepidle, 60)

        tcp_keepintvl = getattr(socket, "TCP_KEEPINTVL", None)
        if tcp_keepintvl is not None:
            socket_object.setsockopt(socket.IPPROTO_TCP, tcp_keepintvl, 10)

        tcp_keepcnt = getattr(socket, "TCP_KEEPCNT", None)
        if tcp_keepcnt is not None:
            socket_object.setsockopt(socket.IPPROTO_TCP, tcp_keepcnt, 5)

        logger.info("TCP keep-alive settings successfully applied to socket")
    except Exception as exception:
        logger.warning(
            "Error enabling TCP keep-alive on the socket",
            error=str(exception),
        )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
