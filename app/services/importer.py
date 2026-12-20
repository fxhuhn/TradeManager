"""
Import- und Directory-Watcher-Dienste für Order-CSV-Dateien.

Überwacht ein konfiguriertes Verzeichnis nach CSV-Dateien mit Orders,
validiert deren Inhalt, führt Kapitalallokation und Downscaling durch,
speichert die Orders in der Datenbank und reiht sie in die Execution Queue ein.
"""

import asyncio
import dataclasses
import json
import re
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import aiosqlite
import structlog
from ib_async import IB

from app.core.config import Config
from app.core.db import transaction
from app.core.logging_setup import TAG_FILE_ERROR
from app.core.models import LegRow
from app.services.csv_reader import load_csv, validate_group
from app.services.notifier import TelegramNotifier
from app.trading.error_codes import consume_short_locate_rejections
from app.trading.future_resolver import resolve_active_future_contract

logger = structlog.get_logger()

# Erlaubte Wochentage für DipBuyer-Entries: Montag (0), Dienstag (1), Donnerstag (3)
DIPBUYER_ALLOWED_WEEKDAYS: tuple[int, ...] = (0, 1, 3)


@dataclass(frozen=True)
class AccountBalanceMetrics:
    """Kontowerte fuer die Sizing-Berechnung und Überwachung."""

    net_liquidation_value: Decimal
    available_funds_value: Decimal
    total_cash_value: Decimal
    maint_margin_req: Decimal = Decimal("0.0")
    cushion_pct: Decimal = Decimal("100.0")
    buying_power: Decimal = Decimal("0.0")


@dataclass
class BatchCashBudget:
    """Verfolgt das verbleibende freie Futures-Cash und kumuliertes Equity-Kapital während eines CSV-Import-Batches."""

    available_futures_cash: Decimal
    allocated_equity_funds: Decimal = Decimal("0.0")
    allocated_equity_margin: Decimal = Decimal("0.0")


async def csv_directory_watcher(
    db_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    interactive_brokers: IB,
    directory_path: Path,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    config: Config,
    interval_seconds: int = 60,
) -> None:
    """
    Hintergrunddienst zur kontinuierlichen Überwachung eines Verzeichnisses.

    Sucht nach Dateien des Musters 'orders_YYYY_MM_DD.csv', validiert diese und
    importiert sie. Erfolgreiche CSV-Dateien werden in '.csv.bak' umbenannt.
    Fehlerhafte Dateien werden in '.csv.err' umbenannt.
    """
    logger.info(
        "Starting CSV Directory Watcher background service",
        directory=str(directory_path),
        interval=interval_seconds,
    )

    date_pattern = re.compile(r"^orders_\d{4}_\d{2}_\d{2}\.csv$")
    warned_file_names: set[str] = set()

    while True:
        try:
            await _scan_and_process_directory(
                db_factory=db_factory,
                interactive_brokers=interactive_brokers,
                directory_path=directory_path,
                queue=queue,
                notifier=notifier,
                config=config,
                date_pattern=date_pattern,
                warned_file_names=warned_file_names,
            )
        except asyncio.CancelledError:
            logger.info("CSV Directory Watcher was cancelled.")
            raise
        except Exception as exception:
            logger.error("Error in CSV Directory Watcher loop", error=str(exception))

        await asyncio.sleep(interval_seconds)


async def _scan_and_process_directory(
    db_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    interactive_brokers: IB,
    directory_path: Path,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    config: Config,
    date_pattern: re.Pattern[str],
    warned_file_names: set[str],
) -> None:
    """Scans the directory for matching CSV files and processes them if connected."""
    if not (directory_path.exists() and directory_path.is_dir()):
        return

    # Clean up files that were deleted/archived
    existing_order_file_names = {
        file_path.name
        for file_path in directory_path.glob("orders_*.csv")
        if date_pattern.match(file_path.name)
    }
    warned_file_names &= existing_order_file_names

    for file_path in sorted(directory_path.glob("orders_*.csv")):
        if not date_pattern.match(file_path.name):
            continue

        if not interactive_brokers.isConnected():
            await _handle_disconnected_watcher(
                file_name=file_path.name,
                warned_file_names=warned_file_names,
                notifier=notifier,
            )
            continue

        warned_file_names.discard(file_path.name)
        await _process_daily_csv_file(
            db_factory=db_factory,
            interactive_brokers=interactive_brokers,
            csv_file=file_path,
            queue=queue,
            notifier=notifier,
            config=config,
        )


async def _handle_disconnected_watcher(
    file_name: str,
    warned_file_names: set[str],
    notifier: TelegramNotifier,
) -> None:
    """Sends a single Telegram alert when TWS connection is down for an import."""
    if file_name in warned_file_names:
        return

    logger.warning("TWS not connected. Postponing CSV import.", file=file_name)
    await notifier.send_importer_info(
        file_name=file_name,
        status="Wartend",
        details="TWS nicht verbunden. Import pausiert, bis Verbindung steht.",
        emoji="⏳",
        title="IMPORT PAUSIERT",
    )
    warned_file_names.add(file_name)


async def run_csv_import(
    db: aiosqlite.Connection,
    interactive_brokers: IB,
    csv_path: Path,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    config: Config,
) -> list[str]:
    """
    Orchestriert den Import einer einzelnen CSV-Order-Datei.

    Führt Sicherheitsprüfungen durch, lädt die CSV-Daten, berechnet das
    Downscaling und speichert die validierten Trade-Gruppen in der Datenbank.
    """
    logger.info("Starting CSV import", file=str(csv_path))

    # 1. DoS Ressourcenschutz-Check
    if not await _check_csv_dos_limits(csv_path, config, notifier):
        return []

    # 2. CSV laden und gruppieren
    grouped_legs = load_csv(csv_path)
    if not grouped_legs:
        logger.info("No trade groups found for import")
        return []

    # 3. Gruppen einzeln validieren, sizing anpassen und in DB verbuchen
    filename_match = re.match(r"^orders_(\d{4})_(\d{2})_(\d{2})\.csv$", csv_path.name)
    current_weekday: int | None = None
    if filename_match:
        try:
            year = int(filename_match.group(1))
            month = int(filename_match.group(2))
            day = int(filename_match.group(3))
            current_weekday = datetime(year, month, day).weekday()
        except ValueError as exception:
            logger.warning(
                "Could not parse date from CSV filename. Falling back.",
                filename=csv_path.name,
                error=str(exception),
            )

    batch_cash_budget: BatchCashBudget = BatchCashBudget(
        available_futures_cash=Decimal("0.0")
    )
    if config.futures.bafin_cash_protection:
        try:
            primary_account = resolve_account_id(interactive_brokers, "")
            balance_metrics = await fetch_account_balance_metrics(
                interactive_brokers, primary_account
            )
            total_cash = balance_metrics.total_cash_value
            existing_futures_margin = Decimal("0.0")
            for pos in interactive_brokers.positions():
                raw_sec_type = getattr(pos.contract, "secType", "")
                if raw_sec_type == "FUT" and pos.position != 0:
                    pos_symbol = getattr(pos.contract, "symbol", "") or getattr(
                        pos.contract, "localSymbol", ""
                    )
                    req = config.futures.get_margin_requirement(pos_symbol)
                    existing_futures_margin += abs(Decimal(str(pos.position))) * req

            avail_cash = max(Decimal("0.0"), total_cash - existing_futures_margin)
            batch_cash_budget = BatchCashBudget(available_futures_cash=avail_cash)
            logger.debug(
                "Initialized batch cash budget for futures",
                total_cash=float(total_cash),
                existing_futures_margin=float(existing_futures_margin),
                available_futures_cash=float(avail_cash),
            )
        except Exception as budget_error:
            batch_cash_budget = BatchCashBudget(available_futures_cash=Decimal("0.0"))
            logger.error(
                "Could not initialize batch futures cash budget. Failing closed with 0.0 available futures cash.",
                error=str(budget_error),
            )

    # Reine Exit-Gruppen (ohne ENTRY) stets vor neuen ENTRY-Gruppen verarbeiten (Same-Day-Re-Entry / Cover-Priorität)
    ordered_groups = sorted(
        grouped_legs.items(),
        key=lambda item: any(leg.bracket_role == "ENTRY" for leg in item[1]),
    )

    imported_group_ids: list[str] = []
    for trade_group_id, raw_legs in ordered_groups:
        is_queued = await _process_and_upsert_group(
            db=db,
            interactive_brokers=interactive_brokers,
            trade_group_id=trade_group_id,
            raw_legs=raw_legs,
            queue=queue,
            notifier=notifier,
            config=config,
            current_weekday=current_weekday,
            batch_cash_budget=batch_cash_budget,
        )
        if is_queued:
            imported_group_ids.append(trade_group_id)

    return imported_group_ids


async def _process_daily_csv_file(
    db_factory: Callable[[], Awaitable[aiosqlite.Connection]],
    interactive_brokers: IB,
    csv_file: Path,
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    config: Config,
) -> None:
    """Verarbeitet eine einzelne gefundene CSV-Datei und benennt sie anschließend um."""
    logger.info("New order file detected", file=csv_file.name)

    database_connection = await db_factory()
    try:
        imported_group_ids = await run_csv_import(
            database_connection, interactive_brokers, csv_file, queue, notifier, config
        )

        # Warten, bis alle Orders aus der Queue abgearbeitet sind
        await queue.join()

        # Kontokennzahlen nach Import und Orderübertragung synchronisieren
        try:
            from app.services.account_metrics import sync_and_save_account_metrics

            primary_account_id = resolve_account_id(interactive_brokers, "")
            if primary_account_id:
                await sync_and_save_account_metrics(
                    interactive_brokers, primary_account_id, database_connection
                )
        except Exception as metrics_error:
            logger.warning(
                "Failed to sync account metrics after CSV import",
                error=str(metrics_error),
            )

        archive_dir = csv_file.parent / "archive"
        archive_dir.mkdir(parents=True, exist_ok=True)

        has_failed_or_cancelled = False
        failed_orders_summary: list[dict[str, object]] = []
        if isinstance(imported_group_ids, list) and imported_group_ids:
            file_date: str | None = None
            filename_match = re.match(
                r"^orders_(\d{4})_(\d{2})_(\d{2})\.csv", csv_file.name
            )
            if filename_match:
                file_date = f"{filename_match.group(1)}-{filename_match.group(2)}-{filename_match.group(3)}"

            if file_date:
                query = (
                    "SELECT order_id, trade_group_id, symbol, status FROM orders "
                    "WHERE trade_group_id IN (SELECT value FROM json_each(?)) "
                    "AND ("
                    "  (status = 'Error' AND (transmitted_at IS NULL OR date(transmitted_at) >= ?)) "
                    "  OR (status = 'Cancelled' AND transmitted_at IS NULL AND bracket_role = 'ENTRY')"
                    ")"
                )
                parameters: tuple[object, ...] = (
                    json.dumps(imported_group_ids),
                    file_date,
                )
            else:
                query = (
                    "SELECT order_id, trade_group_id, symbol, status FROM orders "
                    "WHERE trade_group_id IN (SELECT value FROM json_each(?)) "
                    "AND ("
                    "  (status = 'Error' AND (transmitted_at IS NULL OR date(transmitted_at) >= date('now', 'localtime'))) "
                    "  OR (status = 'Cancelled' AND transmitted_at IS NULL AND bracket_role = 'ENTRY')"
                    ")"
                )
                parameters = (json.dumps(imported_group_ids),)

            async with database_connection.execute(query, parameters) as cursor:
                async for row in cursor:
                    failed_orders_summary.append(
                        {
                            "order_id": row["order_id"],
                            "trade_group_id": row["trade_group_id"],
                            "symbol": row["symbol"],
                            "status": row["status"],
                        }
                    )

            # Fachliche Short-Locate-/HTB-Ablehnungen (Error 201) verschieben die Tages-CSV nicht nach .err
            error_order_ids = [
                int(item["order_id"])
                for item in failed_orders_summary
                if item["status"] == "Error" and isinstance(item["order_id"], int)
            ]
            short_locate_rejected_ids = consume_short_locate_rejections(error_order_ids)
            if short_locate_rejected_ids:
                logger.info(
                    "Excluding short-locate/HTB rejected orders from .err archiving (CSV remains .bak)",
                    file=csv_file.name,
                    short_locate_order_ids=sorted(short_locate_rejected_ids),
                )
                failed_orders_summary = [
                    item
                    for item in failed_orders_summary
                    if item["order_id"] not in short_locate_rejected_ids
                ]

            if failed_orders_summary:
                has_failed_or_cancelled = True

        if has_failed_or_cancelled:
            error_path = archive_dir / (csv_file.name + ".err")
            csv_file.rename(error_path)
            failed_details_str = ", ".join(
                f"{item['symbol']} (ID: {item['order_id']}, Status: {item['status']})"
                for item in failed_orders_summary
            )
            logger.warning(
                f"{TAG_FILE_ERROR} Order file completed with cancellations/errors and renamed to .err",
                file=csv_file.name,
                error_file=error_path.name,
                failed_orders=failed_orders_summary,
            )
            details_text = (
                f"Nicht alle Orders konnten übertragen werden. "
                f"Betroffen: {failed_details_str}. Nach .err archiviert."
                if failed_details_str
                else "Nicht alle Orders konnten übertragen werden. Nach .err archiviert."
            )
            await notifier.send_importer_info(
                file_name=csv_file.name,
                status="Verfallen / Fehlerhaft",
                details=details_text,
                emoji="🚨",
                title="DATEI VERFALLEN",
            )
        else:
            backup_path = archive_dir / (csv_file.name + ".bak")
            csv_file.rename(backup_path)

            logger.info(
                "Order file successfully processed and renamed",
                file=csv_file.name,
                backup=backup_path.name,
            )
            await notifier.send_importer_info(
                file_name=csv_file.name,
                status="Erfolgreich",
                details="Eingelesen und nach .bak archiviert.",
                emoji="📁",
                title="DATEI IMPORTIERT",
            )

    except Exception as exception:
        logger.error(
            "Error processing order file",
            file=csv_file.name,
            error=str(exception),
        )

        archive_dir = csv_file.parent / "archive"
        archive_dir.mkdir(parents=True, exist_ok=True)
        error_path = archive_dir / (csv_file.name + ".err")
        try:
            csv_file.rename(error_path)
            logger.warning(
                "Failed order file renamed",
                file=csv_file.name,
                error_file=error_path.name,
            )
            await notifier.send_importer_info(
                file_name=csv_file.name,
                status="Fehler",
                details=f"Nach .err umbenannt. Fehler: {str(exception)}",
                emoji="🚨",
                title="IMPORT-FEHLER",
            )
        except Exception as rename_exception:
            logger.critical(
                "Critical error renaming failed file",
                file=csv_file.name,
                error=str(rename_exception),
            )
    finally:
        await database_connection.close()


async def _check_csv_dos_limits(
    csv_path: Path, config: Config, notifier: TelegramNotifier
) -> bool:
    """Prüft, ob die CSV-Datei die im System konfigurierte maximale Dateigröße überschreitet."""
    if not csv_path.exists():
        return True
    file_size_bytes = csv_path.stat().st_size
    if file_size_bytes > config.app.max_csv_size_bytes:
        logger.error(
            "CSV file exceeds security limit. Import rejected.",
            size=file_size_bytes,
            max_size=config.app.max_csv_size_bytes,
        )
        await notifier.send_importer_info(
            file_name=csv_path.name,
            status="Abgelehnt (DoS-Schutz)",
            details=f"Überschreitet Limit ({file_size_bytes} > {config.app.max_csv_size_bytes} Bytes)",
            emoji="❌",
            title="INTEGRITÄTS-FEHLER",
        )
        return False
    return True


def resolve_account_id(interactive_brokers: IB, account_id: str) -> str:
    """
    Validiert die Account-ID gegen die in TWS verwalteten Konten.

    Falls die Account-ID ein Platzhalter ist oder nicht existiert, wird auf
    den ersten verfügbaren verwalteten Account ausgewichen.
    """
    managed_accounts = interactive_brokers.managedAccounts()
    if not isinstance(managed_accounts, list) or not managed_accounts:
        return account_id
    if account_id in managed_accounts:
        return account_id

    fallback_account = str(managed_accounts[0])
    logger.warning(
        "Account ID from CSV not found in TWS managed accounts. Falling back.",
        csv_account_id=account_id,
        fallback_account_id=fallback_account,
        managed_accounts=managed_accounts,
    )
    return fallback_account


async def _process_and_upsert_group(
    db: aiosqlite.Connection,
    interactive_brokers: IB,
    trade_group_id: str,
    raw_legs: list[LegRow],
    queue: asyncio.Queue[str],
    notifier: TelegramNotifier,
    config: Config,
    current_weekday: int | None = None,
    batch_cash_budget: BatchCashBudget | None = None,
) -> bool:
    """Validiert eine einzelne Gruppe, berechnet das Sizing und speichert sie in der DB."""
    is_valid, error_message = validate_group(trade_group_id, raw_legs)
    if not is_valid:
        logger.error(
            "Validation error in group. Skipping group.",
            trade_group_id=trade_group_id,
            error=error_message,
        )
        await notifier.send_importer_info(
            file_name=trade_group_id,
            status="Übersprungen",
            details=error_message,
            emoji="❌",
            title="VALIDIERUNGSFEHLER",
        )
        return False

    entry_leg = next((leg for leg in raw_legs if leg.bracket_role == "ENTRY"), None)
    first_leg = raw_legs[0]

    # --- ANPASSUNG FÜR DIPBUYER ---
    # Entries für DipBuyer nur an Montag (0), Dienstag (1) und Donnerstag (3) erlauben
    strategy = entry_leg.strategy_name if entry_leg else first_leg.strategy_name
    weekday = (
        current_weekday if current_weekday is not None else datetime.now().weekday()
    )
    if (
        strategy
        and strategy.lower() == "dipbuyer"
        and weekday not in DIPBUYER_ALLOWED_WEEKDAYS
    ):
        # Entry-Leg entfernen, damit keine neue Position aufgebaut wird
        raw_legs = [leg for leg in raw_legs if leg.bracket_role != "ENTRY"]
        entry_leg = None
        if not raw_legs:
            logger.info(
                "Skipping DipBuyer group entirely (no valid legs left after filtering Entry).",
                trade_group_id=trade_group_id,
            )
            return False

        # Sicherstellen, dass die verbleibenden Exits keine Short-Positionen erzeugen
        # Wir prüfen, ob der Entry bereits in der Datenbank existiert (z.B. von Montag/Dienstag/Donnerstag).
        # Falls nicht, ignorieren wir die Exits komplett.
        temp_account = first_leg.account_id
        temp_account = resolve_account_id(interactive_brokers, temp_account)
        async with db.execute(
            "SELECT order_id, status FROM orders WHERE account_id = ? AND trade_group_id = ? AND bracket_role = 'ENTRY'",
            (temp_account, trade_group_id),
        ) as cursor:
            row = await cursor.fetchone()
            if not row or row["status"] in ("Error", "Cancelled"):
                logger.info(
                    "Skipping DipBuyer exits because no active ENTRY exists in DB and today is not Mon/Tue/Thu.",
                    trade_group_id=trade_group_id,
                    entry_status=row["status"] if row else "None",
                )
                return False
    # ----------------------------------------

    account_id = entry_leg.account_id if entry_leg else first_leg.account_id
    account_id = resolve_account_id(interactive_brokers, account_id)

    # --- INSTRUMENT- & KONTRAKT-PINNING AUF BESTEHENDEN AKTIVEN/AUSGEFÜHRTEN ENTRY ---
    # Verhindert, dass EXIT/SL/TP-Orders bei einem Future-Rollover oder Strategie-Wechsel
    # auf einen anderen Kontrakt (z. B. MNQH7 statt MNQZ6) oder ein anderes Instrument aufgelöst werden.
    existing_active_entry: aiosqlite.Row | None = None
    async with db.execute(
        "SELECT symbol, sec_type, exchange, quantity, status FROM orders "
        "WHERE account_id = ? AND trade_group_id = ? AND bracket_role = 'ENTRY' LIMIT 1",
        (account_id, trade_group_id),
    ) as cursor:
        existing_row = await cursor.fetchone()
        if existing_row and existing_row["status"] in (
            "Submitted",
            "PreSubmitted",
            "Filled",
        ):
            existing_active_entry = existing_row

    # --- UNIVERSELLE TRANSFORMATION IN CME-FUTURES (z. B. QQQ -> MNQ, SPY -> MES) ---
    is_future_strategy = config.futures.is_strategy_enabled(strategy)
    source_symbol = first_leg.symbol.strip().upper()
    target_future_symbol = config.futures.asset_mapping.get(source_symbol)
    is_future_transformed = bool(is_future_strategy and target_future_symbol)
    future_symbol = ""

    if existing_active_entry is not None:
        pinned_symbol = str(existing_active_entry["symbol"])
        pinned_sec_type = str(existing_active_entry["sec_type"])
        pinned_exchange = str(existing_active_entry["exchange"])
        pinned_quantity = int(existing_active_entry["quantity"])
        is_future_transformed = pinned_sec_type == "FUT"
        future_symbol = pinned_symbol

        logger.info(
            "Pinning trade group legs to existing active/filled ENTRY contract",
            trade_group_id=trade_group_id,
            pinned_symbol=pinned_symbol,
            pinned_sec_type=pinned_sec_type,
            pinned_exchange=pinned_exchange,
            pinned_quantity=pinned_quantity,
            entry_status=existing_active_entry["status"],
        )

        raw_legs = [
            dataclasses.replace(
                leg,
                symbol=pinned_symbol,
                sec_type=pinned_sec_type,
                exchange=pinned_exchange,
                quantity=pinned_quantity if entry_leg is not None else leg.quantity,
                tif=(
                    "DAY"
                    if is_future_transformed and leg.tif and leg.tif.upper() == "OPG"
                    else leg.tif
                ),
            )
            for leg in raw_legs
        ]
        entry_leg = next((leg for leg in raw_legs if leg.bracket_role == "ENTRY"), None)
        first_leg = raw_legs[0]
    elif is_future_transformed and target_future_symbol is not None:
        try:
            active_contract = await resolve_active_future_contract(
                interactive_brokers,
                symbol=target_future_symbol,
                exchange="CME",
                min_days_to_expiration=config.futures.min_days_to_expiration,
            )
            future_symbol = active_contract.localSymbol
            if not future_symbol:
                raise ValueError(
                    f"Resolved future contract for '{target_future_symbol}' has no localSymbol"
                )
        except Exception as resolve_error:
            logger.error(
                "Failed to resolve active future contract. Aborting trade group import.",
                error=str(resolve_error),
                strategy=strategy,
                source_symbol=source_symbol,
                target_future_symbol=target_future_symbol,
                trade_group_id=trade_group_id,
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Übersprungen (Fail-Closed)",
                details=(
                    f"Future-Auflösung für {source_symbol} ➔ {target_future_symbol} an CME "
                    f"fehlgeschlagen: {resolve_error}. Order-Import abgebrochen."
                ),
                emoji="🚨",
                title="KONTRAKT-AUFLÖSUNG FEHLGESCHLAGEN",
            )
            return False

        logger.debug(
            "Transforming equity order to future contract",
            trade_group_id=trade_group_id,
            strategy=strategy,
            source_symbol=source_symbol,
            resolved_contract=future_symbol,
        )

        raw_legs = [
            dataclasses.replace(
                leg,
                symbol=future_symbol,
                sec_type="FUT",
                exchange="CME",
                quantity=1,
                tif="DAY" if leg.tif and leg.tif.upper() == "OPG" else leg.tif,
            )
            for leg in raw_legs
        ]
        entry_leg = next((leg for leg in raw_legs if leg.bracket_role == "ENTRY"), None)
        first_leg = raw_legs[0]

        await notifier.send_importer_info(
            file_name=trade_group_id,
            status="Future Transformation",
            details=(
                f"Strategie '{strategy}' ({source_symbol}) wurde in 1 Kontrakt "
                f"{target_future_symbol} ({future_symbol}) Future @ CME transformiert. "
                "Order-Sizing wurde auf 1 Kontrakt fixiert."
            ),
            emoji="🔄",
            title="STRATEGIE-TRANSFORMATION",
        )

    if existing_active_entry is not None and entry_leg is not None:
        target_quantity = int(existing_active_entry["quantity"])
    else:
        target_quantity = 1 if is_future_transformed else first_leg.quantity

    if entry_leg and existing_active_entry is None and is_future_transformed:
        if config.futures.bafin_cash_protection and batch_cash_budget is not None:
            required_margin = config.futures.get_margin_requirement(future_symbol)
            if batch_cash_budget.available_futures_cash < required_margin:
                logger.warning(
                    "Future trade group skipped due to BaFin cash protection: Insufficient qualifying cash.",
                    trade_group_id=trade_group_id,
                    future_symbol=future_symbol,
                )
                await notifier.send_importer_info(
                    file_name=trade_group_id,
                    status="Übersprungen (BaFin-Cash-Schutz)",
                    details=(
                        f"Future-Order {future_symbol} ({strategy}) abgelehnt: Verfügbares Cash "
                        f"(${float(batch_cash_budget.available_futures_cash):.2f}) reicht nicht für den "
                        f"erforderlichen Margin-Puffer (${float(required_margin):.2f})."
                    ),
                    emoji="🛡️",
                    title="BAFIN CASH-SCHUTZ",
                )
                return False

            batch_cash_budget.available_futures_cash -= required_margin
            logger.debug(
                "Allocated cash for future order",
                trade_group_id=trade_group_id,
                future_symbol=future_symbol,
                allocated_margin=float(required_margin),
                remaining_cash=float(batch_cash_budget.available_futures_cash),
            )

    if entry_leg and existing_active_entry is None and not is_future_transformed:
        balance_metrics = await fetch_account_balance_metrics(
            interactive_brokers, account_id
        )

        strategy_limit_percentage = Decimal(str(config.account.default_limit_pct))
        strategy_name = entry_leg.strategy_name
        if strategy_name and strategy_name in config.strategy_limits:
            strategy_limit_percentage = Decimal(
                str(config.strategy_limits[strategy_name])
            )

        margin_multiplier = Decimal(str(config.account.margin_multiplier_factor))
        effective_available_funds = balance_metrics.available_funds_value
        effective_total_cash = balance_metrics.total_cash_value
        if batch_cash_budget is not None:
            effective_available_funds = max(
                Decimal("0.0"),
                effective_available_funds - batch_cash_budget.allocated_equity_margin,
            )
            effective_total_cash = max(
                Decimal("0.0"),
                effective_total_cash - batch_cash_budget.allocated_equity_funds,
            )

        maximum_capital_allocation = determine_maximum_capital_allocation(
            net_liquidation_value=balance_metrics.net_liquidation_value,
            available_funds_value=effective_available_funds,
            total_cash_value=effective_total_cash,
            margin_multiplier_factor=margin_multiplier,
            sizing_mode=config.account.sizing_mode,
            allocation_limit_percentage=strategy_limit_percentage,
        )

        logger.debug(
            "Capital sizing calculated",
            trade_group_id=trade_group_id,
            strategy=strategy_name,
            limit_percentage=float(strategy_limit_percentage),
            sizing_mode=config.account.sizing_mode,
            max_allocation=float(maximum_capital_allocation),
            original_quantity=entry_leg.quantity,
        )

        if maximum_capital_allocation <= Decimal("0.0"):
            logger.warning(
                "No available allocation capital. Skipping group.",
                trade_group_id=trade_group_id,
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Übersprungen",
                details=f"Kein verfuegbares Allokations-Kapital fuer Account {account_id}.",
                emoji="⚠️",
                title="KAPITAL-FEHLER",
            )
            return False

        target_quantity = calculate_downscaled_quantity(
            target_quantity=entry_leg.quantity,
            target_price=entry_leg.target_price,
            max_allocation=maximum_capital_allocation,
        )

        if target_quantity < entry_leg.quantity:
            logger.debug(
                "Capital sizing downscaled quantity",
                trade_group_id=trade_group_id,
                original_qty=entry_leg.quantity,
                downscaled_qty=target_quantity,
                max_allocation=float(maximum_capital_allocation),
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Menge Reduziert",
                details=(
                    f"Positionsgröße wurde aufgrund von Kapitalsizing-Regeln von "
                    f"{entry_leg.quantity} auf {target_quantity} Stück reduziert "
                    f"(Max. Allokation: {float(maximum_capital_allocation):.2f} EUR)."
                ),
                emoji="⚖️",
                title="KAPITAL-SIZING",
            )

        if target_quantity <= 0:
            logger.warning(
                "Sizing resulted in Qty <= 0. Skipping group.",
                trade_group_id=trade_group_id,
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Reduziert auf 0",
                details=f"Erforderliches Kapital überschreitet Limit ({float(maximum_capital_allocation):.2f}).",
                emoji="⚠️",
                title="SIZING-FEHLER",
            )
            return False

        if batch_cash_budget is not None and entry_leg.target_price is not None:
            allocated_notional = Decimal(str(target_quantity)) * entry_leg.target_price
            batch_cash_budget.allocated_equity_funds += allocated_notional
            if (
                config.account.sizing_mode == "margin_adjusted_capital"
                and margin_multiplier > Decimal("0.0")
            ):
                batch_cash_budget.allocated_equity_margin += (
                    allocated_notional / margin_multiplier
                )
            else:
                batch_cash_budget.allocated_equity_margin += allocated_notional

    if not entry_leg:
        # 1. Prüfen, ob die Trade-Gruppe bereits final abgewickelt (settled) ist
        async with db.execute(
            "SELECT 1 FROM trades_settlement WHERE account_id = ? AND trade_group_id = ?",
            (account_id, trade_group_id),
        ) as cursor:
            if await cursor.fetchone():
                logger.info(
                    "Skipping standalone exit: Trade group is already settled.",
                    trade_group_id=trade_group_id,
                )
                await notifier.send_importer_info(
                    file_name=trade_group_id,
                    status="Übersprungen",
                    details=f"Exit-Order für {trade_group_id} übersprungen: Trade-Gruppe ist bereits final abgerechnet.",
                    emoji="ℹ️",
                    title="TRADE BEREITS GESCHLOSSEN",
                )
                return False

        # Standalone exit: Validate that an ENTRY order exists in DB and is not in Error/Cancelled status
        async with db.execute(
            "SELECT order_id, status, quantity FROM orders WHERE account_id = ? AND trade_group_id = ? AND bracket_role = 'ENTRY'",
            (account_id, trade_group_id),
        ) as cursor:
            entry_row = await cursor.fetchone()

        if not entry_row or entry_row["status"] in ("Error", "Cancelled"):
            entry_status = entry_row["status"] if entry_row else "None"
            logger.warning(
                "Skipping standalone exit order: matching ENTRY order does not exist or is in Error/Cancelled status.",
                trade_group_id=trade_group_id,
                entry_status=entry_status,
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Übersprungen",
                details=(
                    f"Exit-Order übersprungen: Zugehöriger Entry für {trade_group_id} "
                    f"{'existiert nicht in DB' if not entry_row else f'befindet sich im Status {entry_status}'}."
                ),
                emoji="⚠️",
                title="STANDALONE-EXIT ÜBERSPRUNGEN",
            )
            return False

        # Align exit quantity with the actual quantity of the existing active ENTRY order in the DB
        db_entry_quantity = entry_row["quantity"]
        if db_entry_quantity != target_quantity:
            logger.info(
                "Aligning exit quantity with database ENTRY order quantity",
                trade_group_id=trade_group_id,
                csv_exit_qty=target_quantity,
                db_entry_qty=db_entry_quantity,
            )
            await notifier.send_importer_info(
                file_name=trade_group_id,
                status="Exit-Menge Angepasst",
                details=(
                    f"Die Menge der Exit-Order wurde an die tatsächliche ENTRY-Menge in der Datenbank angepasst "
                    f"(Reduziert von {target_quantity} auf {db_entry_quantity} Stück)."
                ),
                emoji="⚖️",
                title="EXIT-SIZING",
            )
            target_quantity = db_entry_quantity

    legs = [dataclasses.replace(leg, quantity=target_quantity) for leg in raw_legs]

    try:
        await _upsert_trade_group_legs(
            db, trade_group_id, account_id, entry_leg, legs, target_quantity, notifier
        )
        await queue.put(trade_group_id)
        return True
    except ValueError as exception:
        if "Standalone exit order imported" in str(exception):
            logger.warning(
                "Skipped standalone exit order because matching ENTRY order does not exist or has invalid status in DB.",
                trade_group_id=trade_group_id,
                error=str(exception),
            )
            return False
        else:
            raise


def calculate_downscaled_quantity(
    target_quantity: int,
    target_price: Decimal | None,
    max_allocation: Decimal,
) -> int:
    """
    Berechnet die reduzierte Positionsgröße basierend auf dem verfügbaren Kapitallimit.

    Pure Function: Keine I/O-Zugriffe, rein deterministisch und isoliert testbar.
    """
    if target_price is None or target_price <= Decimal("0.0"):
        return target_quantity

    entry_cost = Decimal(str(target_quantity)) * target_price
    if entry_cost <= max_allocation:
        return target_quantity

    quantity_adjusted = int(max_allocation // target_price)
    return max(0, quantity_adjusted)


async def _upsert_trade_group_legs(
    db: aiosqlite.Connection,
    trade_group_id: str,
    account_id: str,
    entry_leg: LegRow | None,
    legs: list[LegRow],
    target_quantity: int,
    notifier: TelegramNotifier,
) -> None:
    """Führt die atomaren INSERT/UPDATE (UPSERT) Operationen in der Datenbank aus."""
    try:
        async with transaction(db):
            entry_order_id = None

            # Prüfen ob dieser Entry bereits in der DB existiert
            async with db.execute(
                "SELECT order_id, status FROM orders WHERE account_id = ? AND trade_group_id = ? AND bracket_role = 'ENTRY'",
                (account_id, trade_group_id),
            ) as cursor:
                row = await cursor.fetchone()

            if row:
                entry_order_id = row["order_id"]
                existing_status = row["status"]
                if existing_status in ("Created", "Error", "Cancelled"):
                    if entry_leg:
                        await db.execute(
                            """
                            UPDATE orders SET
                                symbol = ?, sec_type = ?, exchange = ?, action = ?,
                                quantity = ?, order_type = ?, target_price = ?, tif = ?,
                                strategy_name = ?, status = 'Created', retry_count = 0
                            WHERE order_id = ?
                            """,
                            (
                                entry_leg.symbol,
                                entry_leg.sec_type,
                                entry_leg.exchange,
                                entry_leg.action,
                                target_quantity,
                                entry_leg.order_type,
                                str(entry_leg.target_price)
                                if entry_leg.target_price is not None
                                else None,
                                entry_leg.tif,
                                entry_leg.strategy_name,
                                entry_order_id,
                            ),
                        )
                    else:
                        raise ValueError(
                            f"Standalone exit order imported, but matching ENTRY order in DB is in invalid status '{existing_status}'"
                        )
                else:
                    logger.info(
                        "ENTRY order is already active/completed. Skipping ENTRY write/update.",
                        order_id=entry_order_id,
                        status=existing_status,
                    )
            elif entry_leg:
                entry_order_id = await get_next_temp_id(db)
                await db.execute(
                    """
                    INSERT INTO orders (
                        order_id, parent_id, trade_group_id, account_id, bracket_role,
                        symbol, sec_type, exchange, action, quantity, order_type,
                        target_price, tif, strategy_name, status, retry_count
                    ) VALUES (
                        ?, NULL, ?, ?, 'ENTRY',
                        ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, 'Created', 0
                    )
                    """,
                    (
                        entry_order_id,
                        trade_group_id,
                        account_id,
                        entry_leg.symbol,
                        entry_leg.sec_type,
                        entry_leg.exchange,
                        entry_leg.action,
                        target_quantity,
                        entry_leg.order_type,
                        str(entry_leg.target_price)
                        if entry_leg.target_price is not None
                        else None,
                        entry_leg.tif,
                        entry_leg.strategy_name,
                    ),
                )
            else:
                raise ValueError(
                    "Standalone exit order imported, but no ENTRY order found in DB"
                )

            for leg in legs:
                if leg.bracket_role == "ENTRY":
                    continue

                async with db.execute(
                    """
                    SELECT order_id, status FROM orders
                    WHERE account_id = ? AND trade_group_id = ? AND bracket_role = ? AND order_type = ?
                    ORDER BY CASE WHEN status IN ('PreSubmitted', 'Submitted', 'Filled') THEN 0 ELSE 1 END,
                             order_id DESC
                    LIMIT 1
                    """,
                    (account_id, trade_group_id, leg.bracket_role, leg.order_type),
                ) as cursor:
                    child_row = await cursor.fetchone()

                if child_row:
                    child_order_id = child_row["order_id"]
                    existing_status = child_row["status"]
                    if existing_status in ("Created", "Error", "Cancelled"):
                        await db.execute(
                            """
                            UPDATE orders SET
                                parent_id = ?, symbol = ?, sec_type = ?, exchange = ?, action = ?,
                                quantity = ?, order_type = ?, target_price = ?, tif = ?,
                                strategy_name = ?, status = 'Created', retry_count = 0
                            WHERE order_id = ?
                            """,
                            (
                                entry_order_id,
                                leg.symbol,
                                leg.sec_type,
                                leg.exchange,
                                leg.action,
                                target_quantity,
                                leg.order_type,
                                str(leg.target_price)
                                if leg.target_price is not None
                                else None,
                                leg.tif,
                                leg.strategy_name,
                                child_order_id,
                            ),
                        )
                else:
                    child_order_id = await get_next_temp_id(db)
                    await db.execute(
                        """
                        INSERT INTO orders (
                            order_id, parent_id, trade_group_id, account_id, bracket_role,
                            symbol, sec_type, exchange, action, quantity, order_type,
                            target_price, tif, strategy_name, status, retry_count
                        ) VALUES (
                            ?, ?, ?, ?, ?,
                            ?, ?, ?, ?, ?, ?,
                            ?, ?, ?, 'Created', 0
                        )
                        """,
                        (
                            child_order_id,
                            entry_order_id,
                            trade_group_id,
                            account_id,
                            leg.bracket_role,
                            leg.symbol,
                            leg.sec_type,
                            leg.exchange,
                            leg.action,
                            target_quantity,
                            leg.order_type,
                            str(leg.target_price)
                            if leg.target_price is not None
                            else None,
                            leg.tif,
                            leg.strategy_name,
                        ),
                    )

        logger.info(
            "Trade group successfully imported/updated in DB",
            trade_group_id=trade_group_id,
            qty=target_quantity,
        )

    except Exception as exception:
        logger.error(
            "Error during DB UPSERT of group",
            trade_group_id=trade_group_id,
            error=str(exception),
        )
        await notifier.send_importer_info(
            file_name=trade_group_id,
            status="Fehlgeschlagen",
            details=f"Error: {exception!s}",
            emoji="❌",
            title="DB-FEHLER",
        )
        raise exception


def _extract_account_cache_values(
    account_values_iterable: Iterable[object] | None,
    account_id: str,
    all_relevant_tags: set[str],
) -> dict[str, Decimal]:
    """Extrahiert relevante Kontowerte aus einer Sequenz von AccountValue-Objekten."""
    extracted: dict[str, Decimal] = {}
    if not account_values_iterable:
        return extracted
    for account_value in account_values_iterable:
        if account_id and getattr(account_value, "account", "") != account_id:
            continue
        tag = getattr(account_value, "tag", "")
        if tag not in all_relevant_tags:
            continue
        try:
            raw_value = getattr(account_value, "value", "")
            extracted[tag] = Decimal(str(raw_value))
        except (ValueError, ArithmeticError) as parse_error:
            logger.debug(
                "Skipping non-numeric account cache value",
                tag=tag,
                error=str(parse_error),
            )
            continue
    return extracted


async def fetch_account_balance_metrics(
    interactive_brokers: IB, account_id: str = ""
) -> AccountBalanceMetrics:
    """
    Fragt die wichtigsten Kontowerte (NetLiquidation, AvailableFunds, TotalCashValue,
    MaintMarginReq, Cushion, BuyingPower) von Interactive Brokers ab. Versucht es zuerst
    aus dem Cache (accountValues()) und fällt bei Bedarf auf einen accountSummaryAsync()-Aufruf zurück.
    """
    net_liquidation_value = Decimal("0.0")
    available_funds_value = Decimal("0.0")
    total_cash_value = Decimal("0.0")
    maint_margin_req = Decimal("0.0")
    cushion_pct = Decimal("100.0")
    buying_power = Decimal("0.0")

    core_tags = {"NetLiquidation", "AvailableFunds", "TotalCashValue"}
    extended_tags = {"MaintMarginReq", "Cushion", "BuyingPower"}
    all_relevant_tags = core_tags | extended_tags

    cache_values: dict[str, Decimal] = _extract_account_cache_values(
        interactive_brokers.accountValues(), account_id, all_relevant_tags
    )

    # 1. Wenn Werte nicht sofort im Cache sind (z.B. unmittelbar nach Reconnect),
    # kurz warten, da TWS die Streaming-Updates asynchron per Socket nachliefert.
    if (
        not core_tags.issubset(cache_values.keys())
        and getattr(interactive_brokers, "isConnected", lambda: True)()
    ):
        for _ in range(3):
            await asyncio.sleep(0.1)
            updated_cache = _extract_account_cache_values(
                interactive_brokers.accountValues(), account_id, all_relevant_tags
            )
            cache_values.update(updated_cache)
            if core_tags.issubset(cache_values.keys()):
                break

    # 2. Falls noch unvollständig, im lokalen Wrapper-acctSummary nachsehen
    if not core_tags.issubset(cache_values.keys()):
        wrapper = getattr(interactive_brokers, "wrapper", None)
        acct_summary = getattr(wrapper, "acctSummary", {})
        if acct_summary:
            summary_cached = _extract_account_cache_values(
                acct_summary.values(), account_id, all_relevant_tags
            )
            cache_values.update(summary_cached)

    if core_tags.issubset(cache_values.keys()):
        raw_cushion = cache_values.get("Cushion")
        calc_cushion = Decimal("100.0")
        if raw_cushion is not None:
            calc_cushion = (
                raw_cushion * Decimal("100.0")
                if raw_cushion <= Decimal("1.0")
                else raw_cushion
            )

        logger.info(
            "Account values successfully loaded from cache",
            account=account_id,
            net_liquidation=float(cache_values["NetLiquidation"]),
            available_funds=float(cache_values["AvailableFunds"]),
            total_cash_value=float(cache_values["TotalCashValue"]),
            maint_margin_req=float(cache_values.get("MaintMarginReq", Decimal("0.0"))),
            cushion_pct=float(calc_cushion),
            buying_power=float(cache_values.get("BuyingPower", Decimal("0.0"))),
        )
        return AccountBalanceMetrics(
            net_liquidation_value=cache_values["NetLiquidation"],
            available_funds_value=cache_values["AvailableFunds"],
            total_cash_value=cache_values["TotalCashValue"],
            maint_margin_req=cache_values.get("MaintMarginReq", Decimal("0.0")),
            cushion_pct=calc_cushion,
            buying_power=cache_values.get("BuyingPower", Decimal("0.0")),
        )

    logger.info(
        "Some account values not in cache. Calling accountSummaryAsync.",
        account=account_id,
    )
    retrieved_values: dict[str, Decimal] = dict(cache_values)

    try:
        summary_values = await asyncio.wait_for(
            interactive_brokers.accountSummaryAsync(account_id),
            timeout=10.0,
        )
        if summary_values:
            for account_value in summary_values:
                if account_value.tag not in all_relevant_tags:
                    continue
                try:
                    retrieved_values[account_value.tag] = Decimal(
                        str(account_value.value)
                    )
                except (ValueError, ArithmeticError) as exception:
                    logger.warning(
                        "Invalid value found in Account Summary response",
                        tag=account_value.tag,
                        raw_value=account_value.value,
                        error=str(exception),
                    )

        raw_cushion = retrieved_values.get("Cushion")
        calc_cushion = Decimal("100.0")
        if raw_cushion is not None:
            calc_cushion = (
                raw_cushion * Decimal("100.0")
                if raw_cushion <= Decimal("1.0")
                else raw_cushion
            )

        logger.info(
            "Account values loaded via accountSummaryAsync",
            account=account_id,
            net_liquidation=float(
                retrieved_values.get("NetLiquidation", Decimal("0.0"))
            ),
            available_funds=float(
                retrieved_values.get("AvailableFunds", Decimal("0.0"))
            ),
            total_cash_value=float(
                retrieved_values.get("TotalCashValue", Decimal("0.0"))
            ),
            maint_margin_req=float(
                retrieved_values.get("MaintMarginReq", Decimal("0.0"))
            ),
            cushion_pct=float(calc_cushion),
            buying_power=float(retrieved_values.get("BuyingPower", Decimal("0.0"))),
        )
    except Exception as exception:
        logger.warning(
            "Error loading account summary asynchronously",
            error=str(exception),
        )

    raw_cushion = retrieved_values.get("Cushion")
    calc_cushion = cushion_pct
    if raw_cushion is not None:
        calc_cushion = (
            raw_cushion * Decimal("100.0")
            if raw_cushion <= Decimal("1.0")
            else raw_cushion
        )

    return AccountBalanceMetrics(
        net_liquidation_value=retrieved_values.get(
            "NetLiquidation", net_liquidation_value
        ),
        available_funds_value=retrieved_values.get(
            "AvailableFunds", available_funds_value
        ),
        total_cash_value=retrieved_values.get("TotalCashValue", total_cash_value),
        maint_margin_req=retrieved_values.get("MaintMarginReq", maint_margin_req),
        cushion_pct=calc_cushion,
        buying_power=retrieved_values.get("BuyingPower", buying_power),
    )


def determine_maximum_capital_allocation(
    net_liquidation_value: Decimal,
    available_funds_value: Decimal,
    total_cash_value: Decimal,
    margin_multiplier_factor: Decimal,
    sizing_mode: str,
    allocation_limit_percentage: Decimal,
) -> Decimal:
    """
    Berechnet das maximale Kapitalallokationslimit fuer eine Order.

    Pure Function: Keine Seiteneffekte, rein deterministisch.
    """
    if sizing_mode == "total_cash":
        return total_cash_value

    # Bei Margin-Modus:
    # 1. Berechne theoretisches Limit basierend auf dem Gesamtkapital (Net Liquidation Value)
    margin_adjusted_limit = (
        net_liquidation_value * margin_multiplier_factor * allocation_limit_percentage
    )

    # 2. Begrenze es auf das tatsaechlich verfuegbare Kapital (AvailableFunds) unter Beruecksichtigung des Margin-Faktors,
    #    um eine Ablehnung durch TWS wegen mangelnder Deckung zu vermeiden.
    maximum_buying_power_limit = available_funds_value * margin_multiplier_factor

    return min(margin_adjusted_limit, maximum_buying_power_limit)


async def get_next_temp_id(db: aiosqlite.Connection) -> int:
    """Generiert eine neue negative temporäre ID zur Vermeidung von TWS-ID-Kollisionen."""
    async with db.execute("SELECT MIN(order_id) FROM orders") as cursor:
        row = await cursor.fetchone()
        value = row[0] if row and row[0] is not None else 0
        return min(value, 0) - 1
