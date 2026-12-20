"""
Konfigurations-Verwaltung für das Trading-System.

Lädt globale Einstellungen und Parameter aus config.toml und Umgebungsvariablen
aus .env-Dateien in typsichere Konfigurations-Klassen.
"""

import os
import re

# Da tomllib ab Python 3.11 in der Standardbibliothek ist
import tomllib
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path


@dataclass(frozen=True)
class TwsConfig:
    """Konfiguration für die Verbindung zur Trader Workstation (TWS)."""

    host: str
    port: int
    client_id: int
    connection_timeout_s: float
    reconnect_initial_delay_s: float
    reconnect_max_attempts: int
    reconnect_max_delay_s: float
    request_timeout_s: float
    completed_orders_timeout_s: float
    heartbeat_interval_s: float = 60.0
    heartbeat_timeout_s: float = 15.0
    whatif_timeout_s: float = 10.0
    wan_outage_alert_threshold_s: int = 600
    wan_outage_repeat_alert_s: int = 3600


@dataclass(frozen=True)
class AppConfig:
    """Konfiguration der Kernanwendung und Ausführungsparameter."""

    max_retries: int
    order_rate_limit_s: float
    dead_order_threshold_minutes: int
    alert_watcher_interval_s: int
    csv_watcher_interval_s: int
    order_sync_interval_s: int
    retry_backoff_base_s: float
    shutdown_join_timeout_s: float
    database_timeout_s: float
    max_csv_size_bytes: int
    log_file_path: str
    log_rotation_backup_count: int
    db_backup_interval_s: int = 86400
    reauth_check_interval_s: int = 1800
    max_slippage_pct: float = 0.01


@dataclass(frozen=True)
class AccountConfig:
    """Konto- und Kapitalallokationseinstellungen."""

    default_limit_pct: float
    margin_multiplier_factor: float = 2.0
    sizing_mode: str = "margin_adjusted_capital"
    max_margin_usage_pct: float = 0.80
    min_cushion_pct: float = 0.10


@dataclass(frozen=True)
class TelegramConfig:
    """Konfiguration für Telegram-Benachrichtigungen."""

    bot_token: str
    chat_id: str
    rate_limit_delay_s: float
    request_timeout_s: float
    ibkr_container_name: str = "ibkr"
    docker_socket_path: str = "/var/run/docker.sock"
    enable_commands: bool = True


@dataclass(frozen=True)
class FuturesConfig:
    """Konfiguration für die universelle Signal-Transformation in CME-Futures."""

    asset_mapping: dict[str, str] = field(default_factory=dict)
    enabled_strategies: tuple[str, ...] = field(default_factory=tuple)
    min_days_to_expiration: int = 10
    bafin_cash_protection: bool = True
    margin_requirements: dict[str, Decimal] = field(default_factory=dict)
    default_margin: Decimal = Decimal("3500.0")
    multipliers: dict[str, Decimal] = field(default_factory=dict)
    default_multiplier: Decimal = Decimal("1.0")

    def is_strategy_enabled(self, strategy_name: str | None) -> bool:
        """Prüft, ob eine Strategie für die Future-Transformation freigegeben ist."""
        if "*" in self.enabled_strategies:
            return True
        if not strategy_name:
            return False
        return strategy_name.strip().lower() in self.enabled_strategies

    def get_margin_requirement(self, symbol: str) -> Decimal:
        """Ermittelt den Margin-Puffer für ein Future-Symbol (z. B. MNQ, MNQZ6)."""
        root = symbol.strip().upper()
        if root in self.margin_requirements:
            return self.margin_requirements[root]
        for key, margin in self.margin_requirements.items():
            if root.startswith(key):
                return margin
        return self.default_margin

    def get_multiplier(self, symbol: str) -> Decimal:
        """Ermittelt den Kontrakt-Multiplikator für ein Future-Symbol (z. B. MES -> 5.0, MNQ -> 2.0)."""
        root = symbol.strip().upper()
        if root in self.multipliers:
            return self.multipliers[root]
        for key, mult in self.multipliers.items():
            if root.startswith(key):
                return mult
        from app.trading.order_builder import get_contract_multiplier

        res = get_contract_multiplier(symbol, sec_type="FUT")
        if res != Decimal("1.0"):
            return res
        return self.default_multiplier


@dataclass(frozen=True)
class FlexQueryConfig:
    """Konfiguration für IBKR Flex Query Web Service Synchronisation."""

    token: str = ""
    query_id: str = ""
    base_url: str = (
        "https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService"
    )
    max_retries: int = 10
    retry_delay_s: float = 3.0
    sync_time_utc: str = "23:30"
    enabled: bool = False


@dataclass(frozen=True)
class Config:
    """Zentrale Konfigurationsklasse für das gesamte Trading-System."""

    tws: TwsConfig
    app: AppConfig
    account: AccountConfig
    telegram: TelegramConfig
    futures: FuturesConfig = field(default_factory=FuturesConfig)
    flex_query: FlexQueryConfig = field(default_factory=FlexQueryConfig)
    strategy_limits: dict[str, float] = field(default_factory=dict)


VALID_ENV_KEY_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*$")


def load_env(environment_path: Path) -> dict[str, str]:
    """Lädt Schlüssel-Wert-Paare aus einer .env-Datei."""
    environment_variables: dict[str, str] = {}
    if environment_path.exists():
        with open(environment_path, encoding="utf-8") as file_handle:
            for line_number, raw_line in enumerate(file_handle, start=1):
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" in line:
                    key, value = line.split("=", 1)
                    key = key.strip()
                    if not VALID_ENV_KEY_PATTERN.match(key):
                        raise ValueError(
                            f"Ungueltiger Schluesselname '{key}' in .env (Zeile {line_number})"
                        )
                    value = value.strip().strip('"').strip("'")
                    environment_variables[key] = value
    return environment_variables


def _to_int(val: object, default: int = 0) -> int:
    if val is None:
        return default
    if isinstance(val, int):
        return val
    return int(str(val))


def _to_float(val: object, default: float = 0.0) -> float:
    if val is None:
        return default
    if isinstance(val, float | int):
        return float(val)
    return float(str(val))


def _parse_tws_config(
    tws_data: dict[str, object], environment_variables: dict[str, str]
) -> TwsConfig:
    tws_host = (
        os.environ.get("TWS_HOST")
        or environment_variables.get("TWS_HOST")
        or str(tws_data.get("host", "127.0.0.1"))
    )

    tws_port_raw = (
        os.environ.get("TWS_PORT")
        or environment_variables.get("TWS_PORT")
        or tws_data.get("port")
    )
    tws_port = _to_int(tws_port_raw, 7497)

    tws_client_id_raw = (
        os.environ.get("TWS_CLIENT_ID")
        or environment_variables.get("TWS_CLIENT_ID")
        or tws_data.get("client_id")
    )
    tws_client_id = _to_int(tws_client_id_raw, 0)

    return TwsConfig(
        host=tws_host,
        port=tws_port,
        client_id=tws_client_id,
        connection_timeout_s=_to_float(tws_data.get("connection_timeout_s"), 10.0),
        reconnect_initial_delay_s=_to_float(
            tws_data.get("reconnect_initial_delay_s"), 5.0
        ),
        reconnect_max_attempts=_to_int(tws_data.get("reconnect_max_attempts"), 10),
        reconnect_max_delay_s=_to_float(tws_data.get("reconnect_max_delay_s"), 120.0),
        request_timeout_s=_to_float(tws_data.get("request_timeout_s"), 10.0),
        completed_orders_timeout_s=_to_float(
            tws_data.get("completed_orders_timeout_s"), 15.0
        ),
        heartbeat_interval_s=_to_float(tws_data.get("heartbeat_interval_s"), 60.0),
        heartbeat_timeout_s=_to_float(tws_data.get("heartbeat_timeout_s"), 15.0),
        whatif_timeout_s=_to_float(
            os.environ.get("TWS_WHATIF_TIMEOUT_S")
            or environment_variables.get("TWS_WHATIF_TIMEOUT_S")
            or tws_data.get("whatif_timeout_s"),
            10.0,
        ),
        wan_outage_alert_threshold_s=max(
            60, _to_int(tws_data.get("wan_outage_alert_threshold_s"), 600)
        ),
        wan_outage_repeat_alert_s=max(
            300, _to_int(tws_data.get("wan_outage_repeat_alert_s"), 3600)
        ),
    )


def _parse_app_config(app_data: dict[str, object]) -> AppConfig:
    return AppConfig(
        max_retries=_to_int(app_data.get("max_retries"), 3),
        order_rate_limit_s=_to_float(app_data.get("order_rate_limit_s"), 0.02),
        dead_order_threshold_minutes=_to_int(
            app_data.get("dead_order_threshold_minutes"), 15
        ),
        alert_watcher_interval_s=_to_int(app_data.get("alert_watcher_interval_s"), 60),
        csv_watcher_interval_s=_to_int(app_data.get("csv_watcher_interval_s"), 60),
        order_sync_interval_s=_to_int(app_data.get("order_sync_interval_s"), 300),
        retry_backoff_base_s=_to_float(app_data.get("retry_backoff_base_s"), 5.0),
        shutdown_join_timeout_s=_to_float(
            app_data.get("shutdown_join_timeout_s"), 15.0
        ),
        database_timeout_s=_to_float(app_data.get("database_timeout_s"), 30.0),
        max_csv_size_bytes=_to_int(app_data.get("max_csv_size_bytes"), 5242880),
        log_file_path=str(app_data.get("log_file_path", "data/app.log")),
        log_rotation_backup_count=_to_int(app_data.get("log_rotation_backup_count"), 5),
        db_backup_interval_s=_to_int(app_data.get("db_backup_interval_s"), 86400),
        reauth_check_interval_s=_to_int(app_data.get("reauth_check_interval_s"), 1800),
        max_slippage_pct=_to_float(app_data.get("max_slippage_pct"), 0.01),
    )


def _parse_account_config(account_data: dict[str, object]) -> AccountConfig:
    account_config = AccountConfig(
        default_limit_pct=_to_float(account_data.get("default_limit_pct"), 0.05),
        margin_multiplier_factor=_to_float(
            account_data.get("margin_multiplier_factor"), 2.0
        ),
        sizing_mode=str(account_data.get("sizing_mode", "margin_adjusted_capital")),
        max_margin_usage_pct=_to_float(account_data.get("max_margin_usage_pct"), 0.80),
        min_cushion_pct=_to_float(account_data.get("min_cushion_pct"), 0.10),
    )

    if account_config.sizing_mode not in ("margin_adjusted_capital", "total_cash"):
        raise ValueError(
            f"Ungueltiger sizing_mode: {account_config.sizing_mode}. "
            "Erlaubt sind 'margin_adjusted_capital' oder 'total_cash'."
        )
    if account_config.margin_multiplier_factor <= 0.0:
        raise ValueError("margin_multiplier_factor muss groesser als 0 sein.")
    if not (0.0 <= account_config.max_margin_usage_pct <= 1.0):
        raise ValueError("max_margin_usage_pct muss zwischen 0.0 und 1.0 liegen.")
    if not (0.0 <= account_config.min_cushion_pct <= 1.0):
        raise ValueError("min_cushion_pct muss zwischen 0.0 und 1.0 liegen.")

    return account_config


def _parse_telegram_config(
    telegram_data: dict[str, object], environment_variables: dict[str, str]
) -> TelegramConfig:
    telegram_bot_token = os.environ.get(
        "TELEGRAM_BOT_TOKEN"
    ) or environment_variables.get("TELEGRAM_BOT_TOKEN", "")
    telegram_chat_id = os.environ.get("TELEGRAM_CHAT_ID") or environment_variables.get(
        "TELEGRAM_CHAT_ID", ""
    )

    return TelegramConfig(
        bot_token=telegram_bot_token,
        chat_id=telegram_chat_id,
        rate_limit_delay_s=_to_float(telegram_data.get("rate_limit_delay_s"), 1.5),
        request_timeout_s=_to_float(telegram_data.get("request_timeout_s"), 10.0),
        ibkr_container_name=str(telegram_data.get("ibkr_container_name", "ibkr")),
        docker_socket_path=str(
            telegram_data.get("docker_socket_path", "/var/run/docker.sock")
        ),
        enable_commands=bool(telegram_data.get("enable_commands", True)),
    )


def _parse_futures_config(toml_data: dict[str, object]) -> FuturesConfig:
    raw_mapping = toml_data.get("future_asset_mapping")
    asset_mapping: dict[str, str] = {}
    if isinstance(raw_mapping, dict):
        for source, target in raw_mapping.items():
            if isinstance(source, str) and isinstance(target, str):
                cleaned_source = source.strip().upper()
                cleaned_target = target.strip().upper()
                if cleaned_source and cleaned_target:
                    asset_mapping[cleaned_source] = cleaned_target

    raw_strategies = toml_data.get("future_strategies")
    enabled_strategies: list[str] = []
    if isinstance(raw_strategies, dict):
        raw_enabled = raw_strategies.get("enabled")
        if isinstance(raw_enabled, list):
            enabled_strategies = [
                str(item).strip().lower() for item in raw_enabled if str(item).strip()
            ]

    raw_futures = toml_data.get("futures")
    min_days = 10
    bafin_cash_protection = True
    if isinstance(raw_futures, dict):
        if "min_days_to_expiration" in raw_futures:
            min_days = _to_int(raw_futures.get("min_days_to_expiration"), 10)
        if "bafin_cash_protection" in raw_futures:
            bafin_cash_protection = bool(raw_futures.get("bafin_cash_protection"))
    elif "min_days_to_expiration" in toml_data:
        min_days = _to_int(toml_data.get("min_days_to_expiration"), 10)

    raw_margins = toml_data.get("future_margins")
    margin_requirements: dict[str, Decimal] = {}
    default_margin = Decimal("3500.0")
    if isinstance(raw_margins, dict):
        for key, val in raw_margins.items():
            key_clean = str(key).strip().upper()
            if key_clean == "DEFAULT_MARGIN":
                default_margin = Decimal(str(val))
            else:
                margin_requirements[key_clean] = Decimal(str(val))

    raw_multipliers = toml_data.get("future_multipliers")
    multipliers: dict[str, Decimal] = {}
    default_multiplier = Decimal("1.0")
    if isinstance(raw_multipliers, dict):
        for key, val in raw_multipliers.items():
            key_clean = str(key).strip().upper()
            if key_clean == "DEFAULT_MULTIPLIER":
                default_multiplier = Decimal(str(val))
            else:
                multipliers[key_clean] = Decimal(str(val))

    return FuturesConfig(
        asset_mapping=asset_mapping,
        enabled_strategies=tuple(enabled_strategies),
        min_days_to_expiration=min_days,
        bafin_cash_protection=bafin_cash_protection,
        margin_requirements=margin_requirements,
        default_margin=default_margin,
        multipliers=multipliers,
        default_multiplier=default_multiplier,
    )


def _parse_flex_query_config(
    flex_data: dict[str, object], environment_variables: dict[str, str]
) -> FlexQueryConfig:
    token = (
        os.environ.get("IBKR_FLEX_TOKEN")
        or environment_variables.get("IBKR_FLEX_TOKEN", "")
        or str(flex_data.get("token", ""))
    )
    query_id = (
        os.environ.get("IBKR_FLEX_QUERY_ID")
        or environment_variables.get("IBKR_FLEX_QUERY_ID", "")
        or str(flex_data.get("query_id", ""))
    )
    base_url = str(
        flex_data.get(
            "base_url",
            "https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService",
        )
    )
    if not base_url.startswith("https://"):
        raise ValueError(f"FlexQuery base_url must use https:// scheme: {base_url!r}")
    max_retries = _to_int(flex_data.get("max_retries"), 10)
    retry_delay_s = _to_float(flex_data.get("retry_delay_s"), 3.0)
    sync_time_utc = str(flex_data.get("sync_time_utc", "23:30"))
    enabled = bool(flex_data.get("enabled", bool(token and query_id)))

    return FlexQueryConfig(
        token=token,
        query_id=query_id,
        base_url=base_url,
        max_retries=max_retries,
        retry_delay_s=retry_delay_s,
        sync_time_utc=sync_time_utc,
        enabled=enabled,
    )


def load_config(root_path: Path = Path(".")) -> Config:
    """Lädt die Konfiguration aus config.toml und .env."""
    config_toml_path = root_path / "config.toml"
    environment_path = root_path / ".env"

    if not config_toml_path.exists():
        raise FileNotFoundError(
            f"config.toml nicht gefunden unter: {config_toml_path.absolute()}"
        )

    # Laden der TOML-Konfiguration
    with open(config_toml_path, "rb") as file_handle:
        toml_data = tomllib.load(file_handle)

    environment_variables = load_env(environment_path)
    tws_config = _parse_tws_config(toml_data.get("tws", {}), environment_variables)
    app_config = _parse_app_config(toml_data.get("app", {}))
    account_config = _parse_account_config(toml_data.get("account", {}))

    telegram_config = _parse_telegram_config(
        toml_data.get("telegram", {}), environment_variables
    )

    futures_config = _parse_futures_config(toml_data)
    flex_query_config = _parse_flex_query_config(
        toml_data.get("flex_query", {}), environment_variables
    )

    strategy_limits = toml_data.get("strategy_limits", {})
    typed_strategy_limits = {
        strategy_name: float(limit_value)
        for strategy_name, limit_value in strategy_limits.items()
    }

    return Config(
        tws=tws_config,
        app=app_config,
        account=account_config,
        telegram=telegram_config,
        futures=futures_config,
        flex_query=flex_query_config,
        strategy_limits=typed_strategy_limits,
    )
