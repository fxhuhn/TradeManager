"""Tests for TWS configuration parsing and environment variable overrides."""

import os
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from app.core.config import load_config


def test_config_parsing_from_toml(tmp_path: Path) -> None:
    """Verifies that TWS configuration is parsed correctly from config.toml."""
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42
    connection_timeout_s = 5.0
    reconnect_initial_delay_s = 2.0
    reconnect_max_attempts = 5
    reconnect_max_delay_s = 60.0
    request_timeout_s = 5.0
    completed_orders_timeout_s = 10.0
    heartbeat_interval_s = 30.0
    heartbeat_timeout_s = 10.0

    [app]
    max_retries = 3
    order_rate_limit_s = 0.02
    dead_order_threshold_minutes = 15
    alert_watcher_interval_s = 60
    csv_watcher_interval_s = 60
    order_sync_interval_s = 300
    retry_backoff_base_s = 5.0
    shutdown_join_timeout_s = 15.0
    database_timeout_s = 30.0
    max_csv_size_bytes = 5242880
    log_file_path = "data/app.log"
    log_rotation_backup_count = 5

    [account]
    default_limit_pct = 0.05
    margin_multiplier_factor = 2.0
    sizing_mode = "margin_adjusted_capital"
    max_margin_usage_pct = 0.80
    min_cushion_pct = 0.10
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    # Ensure no TWS env vars are present during this test
    with patch.dict(os.environ, {}, clear=False):
        # Remove TWS env keys from os.environ if present to avoid leaking
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)

        config = load_config(tmp_path)

        assert config.tws.host == "10.0.0.1"
        assert config.tws.client_id == 42
        assert config.tws.whatif_timeout_s == 10.0
        assert config.app.max_slippage_pct == 0.01


def test_config_parsing_custom_max_slippage_pct(tmp_path: Path) -> None:
    """Verifies that custom max_slippage_pct is parsed correctly from config.toml."""
    config_content = """
    [tws]
    host = "127.0.0.1"

    [app]
    max_slippage_pct = 0.025
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    config = load_config(tmp_path)
    assert config.app.max_slippage_pct == 0.025


def test_config_parsing_env_overrides(tmp_path: Path) -> None:
    """Verifies TWS configuration properties are overridden by environment variables."""
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42
    connection_timeout_s = 5.0
    reconnect_initial_delay_s = 2.0
    reconnect_max_attempts = 5
    reconnect_max_delay_s = 60.0
    request_timeout_s = 5.0
    completed_orders_timeout_s = 10.0
    heartbeat_interval_s = 30.0
    heartbeat_timeout_s = 10.0

    [app]
    max_retries = 3
    order_rate_limit_s = 0.02
    dead_order_threshold_minutes = 15
    alert_watcher_interval_s = 60
    csv_watcher_interval_s = 60
    order_sync_interval_s = 300
    retry_backoff_base_s = 5.0
    shutdown_join_timeout_s = 15.0
    database_timeout_s = 30.0
    max_csv_size_bytes = 5242880
    log_file_path = "data/app.log"
    log_rotation_backup_count = 5

    [account]
    default_limit_pct = 0.05
    margin_multiplier_factor = 2.0
    sizing_mode = "margin_adjusted_capital"
    max_margin_usage_pct = 0.80
    min_cushion_pct = 0.10
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    env_overrides = {
        "TWS_HOST": "192.168.1.100",
        "TWS_PORT": "8888",
        "TWS_CLIENT_ID": "7",
    }

    with patch.dict(os.environ, env_overrides):
        config = load_config(tmp_path)

        assert config.tws.host == "192.168.1.100"
        assert config.tws.port == 8888
        assert config.tws.client_id == 7


def test_config_parsing_dotenv_overrides(tmp_path: Path) -> None:
    """Verifies TWS configuration properties are overridden by values in .env."""
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42
    connection_timeout_s = 5.0
    reconnect_initial_delay_s = 2.0
    reconnect_max_attempts = 5
    reconnect_max_delay_s = 60.0
    request_timeout_s = 5.0
    completed_orders_timeout_s = 10.0
    heartbeat_interval_s = 30.0
    heartbeat_timeout_s = 10.0

    [app]
    max_retries = 3
    order_rate_limit_s = 0.02
    dead_order_threshold_minutes = 15
    alert_watcher_interval_s = 60
    csv_watcher_interval_s = 60
    order_sync_interval_s = 300
    retry_backoff_base_s = 5.0
    shutdown_join_timeout_s = 15.0
    database_timeout_s = 30.0
    max_csv_size_bytes = 5242880
    log_file_path = "data/app.log"
    log_rotation_backup_count = 5

    [account]
    default_limit_pct = 0.05
    margin_multiplier_factor = 2.0
    sizing_mode = "margin_adjusted_capital"
    max_margin_usage_pct = 0.80
    min_cushion_pct = 0.10
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    dotenv_content = """
    TWS_HOST=172.16.1.5
    TWS_PORT=5000
    TWS_CLIENT_ID=3
    """
    dotenv_file = tmp_path / ".env"
    dotenv_file.write_text(dotenv_content, encoding="utf-8")

    with patch.dict(os.environ, {}, clear=False):
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)

        config = load_config(tmp_path)

        assert config.tws.host == "172.16.1.5"
        assert config.tws.port == 5000
        assert config.tws.client_id == 3


def test_config_parsing_futures_sections(tmp_path: Path) -> None:
    """Verifies that future_asset_mapping and future_strategies are parsed and normalized correctly."""
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42
    connection_timeout_s = 5.0
    reconnect_initial_delay_s = 2.0
    reconnect_max_attempts = 5
    reconnect_max_delay_s = 60.0
    request_timeout_s = 5.0
    completed_orders_timeout_s = 10.0

    [app]
    max_retries = 3
    order_rate_limit_s = 0.02
    dead_order_threshold_minutes = 15
    alert_watcher_interval_s = 60
    csv_watcher_interval_s = 60
    order_sync_interval_s = 300
    retry_backoff_base_s = 5.0
    shutdown_join_timeout_s = 15.0
    database_timeout_s = 30.0
    max_csv_size_bytes = 5242880
    log_file_path = "data/app.log"
    log_rotation_backup_count = 5

    [account]
    default_limit_pct = 0.05
    margin_multiplier_factor = 2.0
    sizing_mode = "margin_adjusted_capital"
    max_margin_usage_pct = 0.80
    min_cushion_pct = 0.10

    [future_asset_mapping]
    qqq = "mnq"
    spy = "mes"

    [future_strategies]
    enabled = ["BounceBandit", "SpxTrend"]
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    with patch.dict(os.environ, {}, clear=False):
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)

        config = load_config(tmp_path)

        assert config.futures.asset_mapping == {"QQQ": "MNQ", "SPY": "MES"}
        assert config.futures.enabled_strategies == ("bouncebandit", "spxtrend")
        assert config.futures.min_days_to_expiration == 10
        assert config.futures.is_strategy_enabled("BounceBandit") is True
        assert config.futures.is_strategy_enabled("SPXTrend") is True
        assert config.futures.is_strategy_enabled("Other") is False
        assert config.futures.is_strategy_enabled(None) is False


def test_futures_config_wildcard_strategy_enabled() -> None:
    """Verifies that FuturesConfig with wildcard '*' enables all strategies."""
    from app.core.config import FuturesConfig

    futures = FuturesConfig(enabled_strategies=("*",))
    assert futures.is_strategy_enabled("AnyStrategy") is True
    assert futures.is_strategy_enabled("TwoPercent") is True
    assert futures.is_strategy_enabled("TGIM") is True


def test_config_parsing_futures_min_days_to_expiration(tmp_path: Path) -> None:
    """Verifies that [futures] min_days_to_expiration is parsed correctly."""
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42

    [app]
    max_retries = 3

    [account]
    default_limit_pct = 0.05

    [futures]
    min_days_to_expiration = 15
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    with patch.dict(os.environ, {}, clear=False):
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)

        config = load_config(tmp_path)
        assert config.futures.min_days_to_expiration == 15


def test_config_parsing_whatif_timeout_toml_and_env_overrides(tmp_path: Path) -> None:
    """Verifies whatif_timeout_s parses from TOML and respects environment variable overrides."""
    # Arrange
    config_content = """
    [tws]
    host = "10.0.0.1"
    port = 9999
    client_id = 42
    connection_timeout_s = 5.0
    reconnect_initial_delay_s = 2.0
    reconnect_max_attempts = 5
    reconnect_max_delay_s = 60.0
    request_timeout_s = 5.0
    completed_orders_timeout_s = 10.0
    whatif_timeout_s = 15.0

    [app]
    max_retries = 3
    order_rate_limit_s = 0.02
    dead_order_threshold_minutes = 15
    alert_watcher_interval_s = 60
    csv_watcher_interval_s = 60
    order_sync_interval_s = 300
    retry_backoff_base_s = 5.0
    shutdown_join_timeout_s = 15.0
    database_timeout_s = 30.0
    max_csv_size_bytes = 5242880
    log_file_path = "data/app.log"
    log_rotation_backup_count = 5

    [account]
    default_limit_pct = 0.05
    margin_multiplier_factor = 2.0
    sizing_mode = "margin_adjusted_capital"
    max_margin_usage_pct = 0.80
    min_cushion_pct = 0.10
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    # Act & Assert: parsed from TOML
    with patch.dict(os.environ, {}, clear=False):
        os.environ.pop("TWS_WHATIF_TIMEOUT_S", None)
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)
        config = load_config(tmp_path)
        assert config.tws.whatif_timeout_s == 15.0

    # Act & Assert: overridden by environment variable
    with patch.dict(os.environ, {"TWS_WHATIF_TIMEOUT_S": "25.0"}):
        config_env = load_config(tmp_path)
        assert config_env.tws.whatif_timeout_s == 25.0


def test_config_parsing_future_multipliers(tmp_path: Path) -> None:
    """Verifies that [future_multipliers] are parsed into FuturesConfig and get_multiplier works."""
    config_content = """
    [tws]
    host = "127.0.0.1"
    port = 7497
    client_id = 1

    [app]
    max_retries = 3

    [account]
    default_limit_pct = 0.05

    [future_multipliers]
    MES = 5.0
    MNQ = 2.0
    CUSTOM = 10.0
    default_multiplier = 1.5
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    with patch.dict(os.environ, {}, clear=False):
        for key in ["TWS_HOST", "TWS_PORT", "TWS_CLIENT_ID"]:
            os.environ.pop(key, None)
        config = load_config(tmp_path)

        assert config.futures.multipliers["MES"] == Decimal("5.0")
        assert config.futures.multipliers["MNQ"] == Decimal("2.0")
        assert config.futures.multipliers["CUSTOM"] == Decimal("10.0")
        assert config.futures.default_multiplier == Decimal("1.5")
        assert config.futures.get_multiplier("MESZ6") == Decimal("5.0")
        assert config.futures.get_multiplier("CUSTOM1") == Decimal("10.0")
        assert config.futures.get_multiplier("UNMAPPED") == Decimal("1.5")


def test_config_parsing_disabled_strategies(tmp_path: Path) -> None:
    """Verifies that [app] disabled_strategies is parsed, normalized, and matched case-insensitively."""
    # Arrange
    config_content = """
    [tws]
    host = "127.0.0.1"

    [app]
    disabled_strategies = ["TurnoverTiming_0.5", "  SomeOther  ", ""]
    """
    config_file = tmp_path / "config.toml"
    config_file.write_text(config_content, encoding="utf-8")

    # Act
    config = load_config(tmp_path)

    # Assert
    assert config.app.disabled_strategies == ("turnovertiming_0.5", "someother")
    assert config.app.is_strategy_disabled("TurnoverTiming_0.5") is True
    assert config.app.is_strategy_disabled("  turnovertiming_0.5 ") is True
    assert config.app.is_strategy_disabled("SOMEOTHER") is True
    assert config.app.is_strategy_disabled("DipBuyer") is False
    assert config.app.is_strategy_disabled("") is False
    assert config.app.is_strategy_disabled(None) is False
