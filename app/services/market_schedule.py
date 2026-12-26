"""
Imperative Shell für tägliche Börsen-Handelszeiten via IBKR ContractDetails.

Fragt einmal pro Markt und lokalem Handelstag die verbindlichen `liquidHours`
über Interactive Brokers ab, kombiniert sie mit dem deterministischen
Early-Close-Guard aus `app.core.market_hours` und stellt die Ergebnisse
sowohl asynchron (für Worker/Watchdog) als auch synchron aus dem Cache
(für nicht-blockierende TWS-Callbacks) bereit.
"""

from __future__ import annotations

import asyncio
import time as monotonic_clock
from dataclasses import dataclass
from datetime import date, datetime
from typing import Final

import structlog
from ib_async import IB, Contract, ContractDetails, Future, Stock

from app.core.market_hours import (
    BERLIN_TIMEZONE,
    MarketKey,
    MarketSessionSchedule,
    combine_future_effective_schedule,
    get_future_moc_activation_datetime,
    get_loc_gtd_cutoff_datetime,
    get_market_key_for_symbol,
    get_timezone_for_market,
    merge_ibkr_with_early_close_guard,
    parse_ibkr_liquid_hours,
)
from app.services.notifier import TelegramNotifier, build_tree_message
from app.trading.future_resolver import calculate_days_to_expiration

logger = structlog.get_logger()

DEFAULT_SCHEDULE_TIMEOUT_SECONDS: Final[float] = 10.0
DEFAULT_FALLBACK_RETRY_SECONDS: Final[float] = 300.0
_MIN_FUTURE_DAYS_TO_EXPIRATION: Final[int] = 1


@dataclass(frozen=True)
class _CachedScheduleEntry:
    """Interner Cache-Eintrag mit Zeitstempel für Provisional-Refresh nach Fallback."""

    schedule: MarketSessionSchedule
    fetched_monotonic: float


def _build_anchor_contract(market: MarketKey) -> Contract:
    """Erstellt den kanonischen IBKR-Ankerkontrakt für einen Markt."""
    if market == "US_EQUITY":
        return Stock("SPY", "SMART", "USD")
    if market == "CME_EQUITY_INDEX":
        return Future(symbol="MES", exchange="CME", currency="USD")
    return Stock("SAP", "SMART", "EUR", primaryExchange="IBIS2")


def _select_contract_details_for_market(
    market: MarketKey,
    details_list: list[ContractDetails],
    target_date: date,
) -> ContractDetails | None:
    """Wählt aus IBKR `reqContractDetailsAsync`-Treffern den maßgeblichen Kontrakt.

    Für CME-Futures liefert die Abfrage ohne Verfallsmonat mehrere Quartalskontrakte.
    Es wird deterministisch der nächste noch aktive Kontrakt (`dte >= 1`) mit
    befüllten `liquidHours` gewählt, da alle MES-Kontrakte identische CME-Zeiten teilen.
    """
    if not details_list:
        return None
    if market != "CME_EQUITY_INDEX":
        for details in details_list:
            if details.liquidHours and details.liquidHours.strip():
                return details
        return details_list[0]

    reference_datetime = datetime.combine(target_date, datetime.min.time())
    valid_candidates: list[tuple[str, ContractDetails]] = []

    for details in details_list:
        if not details.contract or not details.contract.lastTradeDateOrContractMonth:
            continue
        if not details.liquidHours or not details.liquidHours.strip():
            continue
        expiry_string = details.contract.lastTradeDateOrContractMonth
        try:
            days_remaining = calculate_days_to_expiration(
                expiry_string, reference_date=reference_datetime
            )
        except ValueError:
            continue
        if days_remaining >= _MIN_FUTURE_DAYS_TO_EXPIRATION:
            valid_candidates.append((expiry_string, details))

    if not valid_candidates:
        return details_list[0]

    valid_candidates.sort(key=lambda item: item[0])
    return valid_candidates[0][1]


def _format_local_and_berlin_time(timestamp: datetime | None) -> str:
    """Formatiert einen Zeitstempel kompakt in lokaler Börsenzeit und Europe/Berlin."""
    if timestamp is None:
        return "—"
    berlin_time = timestamp.astimezone(BERLIN_TIMEZONE)
    tz_label = timestamp.tzname() or ""
    return f"{timestamp.strftime('%H:%M')} {tz_label} ({berlin_time.strftime('%H:%M')} MEZ)"


class MarketScheduleService:
    """Verwaltet und cached tägliche Börsen-Handelszeiten über IBKR ContractDetails."""

    def __init__(
        self,
        interactive_brokers: IB,
        notifier: TelegramNotifier | None = None,
        timeout_seconds: float = DEFAULT_SCHEDULE_TIMEOUT_SECONDS,
        fallback_retry_seconds: float = DEFAULT_FALLBACK_RETRY_SECONDS,
    ) -> None:
        """Initialisiert den Service mit IBKR-Client und optionalem Telegram-Notifier."""
        self._interactive_brokers: IB = interactive_brokers
        self._notifier: TelegramNotifier | None = notifier
        self._timeout_seconds: float = timeout_seconds
        self._fallback_retry_seconds: float = fallback_retry_seconds
        self._cache: dict[tuple[MarketKey, date], _CachedScheduleEntry] = {}
        self._notified_special_days: set[tuple[MarketKey, date]] = set()
        self._lock: asyncio.Lock = asyncio.Lock()

    def _resolve_target_date(
        self,
        market: MarketKey,
        target_date: date | None,
    ) -> date:
        """Bestimmt das lokale Handelsdatum in der Börsen-Zeitzone des Markts."""
        if target_date is not None:
            return target_date
        return datetime.now(get_timezone_for_market(market)).date()

    def _is_cache_entry_valid(self, entry: _CachedScheduleEntry) -> bool:
        """Prüft, ob ein Cache-Eintrag gültig ist oder nach Fallback neu geladen werden soll."""
        if entry.schedule.source != "DETERMINISTIC_FALLBACK":
            return True
        if not self._interactive_brokers.isConnected():
            return True
        elapsed = monotonic_clock.monotonic() - entry.fetched_monotonic
        return elapsed < self._fallback_retry_seconds

    async def warmup_today(self) -> None:
        """Lädt die heutigen Handelszeiten für US-Aktien und CME-Futures vorab.

        XETRA wird bewusst nicht beim Start vorgewärmt, sondern erst bei Bedarf
        (lazy) beim ersten '.DE'-Symbol abgefragt.
        """
        for market in ("US_EQUITY", "CME_EQUITY_INDEX"):
            try:
                await self.get_schedule(market)
            except Exception as exception:
                logger.warning(
                    "Warmup for market schedule failed",
                    market=market,
                    error=str(exception),
                )

    async def get_schedule(
        self,
        market: MarketKey,
        target_date: date | None = None,
    ) -> MarketSessionSchedule:
        """Liefert den tagesaktuellen Handelszeiten-Plan für einen Markt (mit Cache)."""
        resolved_date = self._resolve_target_date(market, target_date)
        cache_key = (market, resolved_date)

        existing = self._cache.get(cache_key)
        if existing is not None and self._is_cache_entry_valid(existing):
            return existing.schedule

        async with self._lock:
            existing = self._cache.get(cache_key)
            if existing is not None and self._is_cache_entry_valid(existing):
                return existing.schedule

            ibkr_schedule = await self._fetch_ibkr_schedule(market, resolved_date)
            final_schedule = merge_ibkr_with_early_close_guard(
                market, ibkr_schedule, resolved_date
            )
            self._cache[cache_key] = _CachedScheduleEntry(
                schedule=final_schedule,
                fetched_monotonic=monotonic_clock.monotonic(),
            )
            await self._log_and_notify_special_schedule(final_schedule)
            return final_schedule

    async def get_effective_schedule_for_order(
        self,
        symbol: str,
        sec_type: str = "STK",
        target_date: date | None = None,
    ) -> MarketSessionSchedule:
        """Ermittelt den effektiven Handelszeiten-Plan für eine konkrete Order.

        Für CME-Futures ('FUT') wird der frühere Marktschluss aus US-ETF (`US_EQUITY`)
        und CME-Future (`CME_EQUITY_INDEX`) gebildet.
        """
        market = get_market_key_for_symbol(symbol, sec_type)
        if market != "CME_EQUITY_INDEX":
            return await self.get_schedule(market, target_date=target_date)

        us_schedule = await self.get_schedule("US_EQUITY", target_date=target_date)
        cme_schedule = await self.get_schedule(
            "CME_EQUITY_INDEX", target_date=target_date
        )
        return combine_future_effective_schedule(us_schedule, cme_schedule)

    def get_cached_schedule(
        self,
        symbol: str,
        sec_type: str = "STK",
        target_date: date | None = None,
    ) -> MarketSessionSchedule | None:
        """Synchroner, nicht-blockierender Cache-Zugriff für TWS-Callbacks."""
        market = get_market_key_for_symbol(symbol, sec_type)
        resolved_date = self._resolve_target_date(market, target_date)

        if market != "CME_EQUITY_INDEX":
            entry = self._cache.get((market, resolved_date))
            return entry.schedule if entry is not None else None

        us_entry = self._cache.get(("US_EQUITY", resolved_date))
        cme_entry = self._cache.get(("CME_EQUITY_INDEX", resolved_date))
        if us_entry is not None and cme_entry is not None:
            return combine_future_effective_schedule(
                us_entry.schedule, cme_entry.schedule
            )
        if cme_entry is not None:
            return cme_entry.schedule
        return us_entry.schedule if us_entry is not None else None

    async def _fetch_ibkr_schedule(
        self,
        market: MarketKey,
        target_date: date,
    ) -> MarketSessionSchedule | None:
        """Fragt `reqContractDetailsAsync` bei IBKR ab und parst `liquidHours`."""
        if not self._interactive_brokers.isConnected():
            logger.warning(
                "IBKR not connected while resolving market schedule; using deterministic fallback",
                market=market,
                trade_date=target_date.isoformat(),
            )
            return None

        anchor_contract = _build_anchor_contract(market)
        try:
            details_list: list[ContractDetails] = await asyncio.wait_for(
                self._interactive_brokers.reqContractDetailsAsync(anchor_contract),
                timeout=self._timeout_seconds,
            )
        except TimeoutError:
            logger.warning(
                "Timeout fetching IBKR contract details for market schedule",
                market=market,
                timeout_seconds=self._timeout_seconds,
            )
            return None
        except Exception as exception:
            logger.warning(
                "Error fetching IBKR contract details for market schedule",
                market=market,
                error=str(exception),
            )
            return None

        selected_details = _select_contract_details_for_market(
            market, details_list, target_date
        )
        if selected_details is None:
            logger.warning(
                "Empty IBKR contract details response for market schedule",
                market=market,
            )
            return None

        raw_liquid_hours = selected_details.liquidHours or ""
        raw_time_zone_id = selected_details.timeZoneId or ""
        parsed_schedule, used_tz_fallback = parse_ibkr_liquid_hours(
            market=market,
            liquid_hours=raw_liquid_hours,
            time_zone_id=raw_time_zone_id,
            target_date=target_date,
        )
        if used_tz_fallback:
            logger.warning(
                "Unknown IBKR timeZoneId encountered; used market default timezone",
                market=market,
                time_zone_id=raw_time_zone_id,
            )
        if parsed_schedule is None:
            logger.warning(
                "Could not parse target date from IBKR liquidHours; using deterministic fallback",
                market=market,
                trade_date=target_date.isoformat(),
            )
        return parsed_schedule

    async def _log_and_notify_special_schedule(
        self,
        schedule: MarketSessionSchedule,
    ) -> None:
        """Loggt Sonder-Handelstage und sendet einmal täglich einen Telegram-Hinweis."""
        # Reguläre Wochenenden (Sa/So) sind kein meldepflichtiger Börsenfeiertag
        if schedule.is_closed and schedule.trade_date.weekday() >= 5:
            return

        if not (
            schedule.is_early_close
            or schedule.is_closed
            or schedule.source == "IBKR_PLUS_GUARD"
        ):
            return

        if schedule.source == "IBKR_PLUS_GUARD":
            logger.warning(
                "Deterministic early-close guard tightened IBKR market close",
                market=schedule.market,
                trade_date=schedule.trade_date.isoformat(),
                rth_close=schedule.rth_close.isoformat()
                if schedule.rth_close
                else None,
            )

        notify_key = (schedule.market, schedule.trade_date)
        if notify_key in self._notified_special_days:
            return
        self._notified_special_days.add(notify_key)

        logger.info(
            "Special market session schedule detected",
            market=schedule.market,
            trade_date=schedule.trade_date.isoformat(),
            is_early_close=schedule.is_early_close,
            is_closed=schedule.is_closed,
            rth_close=schedule.rth_close.isoformat() if schedule.rth_close else None,
            source=schedule.source,
        )

        if self._notifier is None or not self._notifier.is_active:
            return

        if schedule.is_closed:
            title = "BÖRSENFEIERTAG ERKANNT (GESCHLOSSEN)"
            emoji = "📅"
            rows = [
                ("Markt", f"<code>{schedule.market}</code>"),
                ("Datum", f"<code>{schedule.trade_date.isoformat()}</code>"),
                ("Status", "Kein regulärer Handel (CLOSED)"),
                ("Quelle", f"<code>{schedule.source}</code>"),
            ]
        else:
            title = "VERKÜRZTER HANDELSTAG ERKANNT (EARLY CLOSE)"
            emoji = "⏰"
            rows = [
                ("Markt", f"<code>{schedule.market}</code>"),
                ("Datum", f"<code>{schedule.trade_date.isoformat()}</code>"),
                ("Marktschluss", _format_local_and_berlin_time(schedule.rth_close)),
                (
                    "LMT-GTD Cut-Off",
                    _format_local_and_berlin_time(
                        get_loc_gtd_cutoff_datetime(schedule)
                    ),
                ),
                (
                    "Future-MOC Aktiv",
                    _format_local_and_berlin_time(
                        get_future_moc_activation_datetime(schedule)
                    ),
                ),
                ("Quelle", f"<code>{schedule.source}</code>"),
            ]

        message = build_tree_message(title=title, emoji=emoji, rows=rows)
        try:
            await self._notifier.send_message(message)
        except Exception as notify_error:
            logger.warning(
                "Failed to send special market session Telegram notice",
                market=schedule.market,
                error=str(notify_error),
            )
