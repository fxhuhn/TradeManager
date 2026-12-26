# TradeManager: High-Level System Architecture

This document describes the high-level architecture, dataflow topologies, and invariants of the **Interactive Brokers Equities Trading System (TradeManager)**.

---

## 1. System Context & Overview

TradeManager is an automated equities trading execution and settlement system designed to process daily target portfolios via Interactive Brokers (IBKR). The system functions asynchronously, consuming daily targets from a structured CSV, scaling order sizing dynamically relative to available capital, and executing order groups via IBKR TWS/Gateway while maintaining high-precision local state and real-time alerts.

```mermaid
flowchart TB
    subgraph Filesystem
        CSV[orders_YYYY_MM_DD.csv]
    end

    subgraph Imperative Shell [Imperative Shell: Side Effects & Orchestration]
        Watcher[csv_directory_watcher]
        Importer[importer.py: Import & BaFin Guard]
        DB[(SQLite WAL DB)]
        Queue(((asyncio.Queue)))
        Worker[execution_worker.py]
        Callbacks[callbacks.py: TwsCallbacksManager]
        Notifier[notifier.py: TelegramNotifier]
        Alerts[alert_watcher.py: AlertWatcher]
        Recovery[recovery.py: Status Sync]
        Bot[telegram_bot.py: TelegramCommandListener]
        DockerMgr[container_manager.py: DockerContainerManager]
    end

    subgraph Functional Core [Functional Core: Pure Math & Rules]
        CSVReader[csv_reader.py: Bracket Validation]
        OrderBuilder[order_builder.py: ib_async Orders]
        ErrorCodes[error_codes.py: Error Classification]
        Settlement[settlement.py: VWAP & PnL Math]
    end

    subgraph External [External Interfaces]
        IBKR((IBKR TWS / Gateway))
        Telegram((Telegram API))
        DockerDaemon((/var/run/docker.sock))
    end

    %% Flow connections
    CSV -->|Detect file| Watcher
    Watcher -->|Raw strings| CSVReader
    CSVReader -->|LegRow structures| Watcher
    Watcher -->|Import & BaFin futures check| Importer
    Importer -->|UPSERT orders| DB
    Importer -->|Push trade_group_id| Queue

    Queue -->|Pop trade_group_id| Worker
    Worker -->|Fetch orders| DB
    Worker -->|Pre-Trade Simulation| IBKR
    Worker -->|Build contract & order| OrderBuilder
    Worker -->|Transmit order groups| IBKR
    Worker -->|Update order IDs| DB

    IBKR -->|Events / status / fills| Callbacks
    Callbacks -->|Write Executions / Orders| DB
    Callbacks -->|Trigger PnL| Settlement
    Settlement -->|Calculate VWAP & Net PnL| Callbacks
    Callbacks -->|Persist Settlement| DB
    Callbacks -->|Send Messages| Notifier
    
    Alerts -.->|Read & Scan| DB
    Alerts -.->|Dead Order / Slippage| Notifier
    Recovery -.->|Sync Active Orders| IBKR
    Recovery -.->|Sync Database State| DB

    Notifier -->|Send Alert / Status HTML & Buttons| Telegram
    Telegram -->|Commands / Callbacks| Bot
    Bot -->|Restart Container Request| DockerMgr
    DockerMgr -->|POST /containers/restart| DockerDaemon
    Bot -.->|Awaken Loop| Recovery
```

---

## 2. Architectural Design Patterns & Invariants

The system is constructed around a strict set of architectural rules to ensure deterministic execution, high reliability, and error resilience:

### 2.1 Functional Core / Imperative Shell Split
- **Functional Core (Pure Logic)**: All validation, mathematical calculations (e.g., downscaling trade size, computing PnL, classifying error codes, building orders) are side-effect-free pure functions. They are deterministic, do not access files, databases, network sockets, or time, and are easily testable.
- **Imperative Shell (State & I/O)**: All database writes, API calls, time checks, and directory polling are isolated to the outer boundary. High-level orchestrators load data, delegate decisions to the Functional Core, and persist the results.

### 2.2 Global Constraints & Standards
1. **Python 3.12+ Async Design**: The application runs completely in a single-threaded `asyncio` event loop. All blocking operations (database queries, network calls, file reads) are handled non-blocking.
2. **Decimal Financial Precision**: Every price, quantity, commission, and profit/loss calculation uses Python's standard `Decimal` class instead of binary floats, avoiding floating-point rounding errors.
3. **SQLite WAL Mode**: The local relational database is configured to use Write-Ahead Logging (`PRAGMA journal_mode=WAL`) to allow concurrent reads and prevent writer blocks during active execution periods.
4. **Stateless Execution Layers**: The core execution workers and state recovery loops do not hold in-memory execution state. The single source of truth is the SQLite database, synced continuously with the TWS socket.

---

## 3. Dataflow Topologies

### 3.1 Import, Sizing & Queueing
1. **File Watcher Detection**: A background task polls for `orders_YYYY_MM_DD.csv` in `data/orders/` (see [doc/csv_interface.md](file:///Users/produktmanagement/Python/github/TradeManager/doc/csv_interface.md) for the exhaustive CSV interface contract). If found, a sizing check is initiated.
2. **Futures Cash Protection (BaFin)**: Position sizing and strategy allocation are performed upstream. Under BaFin cash protection rules, a batch cash budget reserves required margin for each futures trade group, skipping groups if qualifying cash is exhausted. Equity orders are imported at upstream quantities and validated by TWS What-If margin simulation prior to transmission.
3. **Database Insertion**: Orders are saved to SQLite with negative temporary parent/child IDs (to maintain bracket structures before TWS ID assignment).
4. **Worker Queueing**: Valid trade groups are pushed to an asynchronous processing queue (`asyncio.Queue`).

### 3.2 Order Execution
1. **Queue Consumer**: An execution worker pops trade groups and evaluates them sequentially.
2. **Cushion & Pre-Trade Simulation**: Checks local account margins. A dry-run `whatIf=True` order is simulated on the IBKR Gateway. If margin usage exceeds `max_margin_usage_pct` or available cushion is below `min_cushion_pct`, the order fails.
3. **ID Assignment**: The worker locks TWS ID allocation, fetches a valid TWS order ID, and replaces the negative temporary IDs in SQLite (relying on `ON UPDATE CASCADE` foreign keys to update child brackets).
4. **Atomic Transmission**: Parent entry orders are transmitted with `transmit=False`. Once all child stop/limit exits are queued in TWS, the final exit order is sent with `transmit=True` to activate the entire bracket.

### 3.3 Callbacks, Settlement & Alerting
1. **Real-time Callbacks**: Fills (`execDetailsEvent`) and status updates (`orderStatusEvent`) write to local tables.
2. **PnL & VWAP Consolidation**: Upon exit fill, the settlement module fetches execution entries, calculates average entry/exit VWAP, commissions, slippage, and net PnL, then persists the record in `trades_settlement`.
3. **Telegram Notification**: Formatted HTML summaries are sent via the rate-limited Telegram client.
4. **Background Alerting**: An independent watchdog scans the database for stuck orders (no status change for over threshold time) or excessive slippage and reports anomalies immediately.
5. **Position Reconciliation & Liquidation Recovery**: Periodic reconciliation (`reconcile_broker_positions`) compares signed local net positions against broker holdings across Long, Short, and netted Long+Short pairs (`delta_qty = broker_qty - db_net_qty`). External closes or buy-ins trigger group-scoped cancellation of orphaned child exit orders (`SL`, `TP`, `EXIT`), synthetic settlement generation, and high-priority Telegram alerts.

---

## 4. Public Component Reference

This section provides a detailed reference of all public classes and functions in the system, grouped by source module.

### 4.1 Module: `app.core.config`
- `TwsConfig` (Class): Configuration for connection to Interactive Brokers TWS/Gateway.
- `AppConfig` (Class): Application-level settings such as loop intervals, thresholds, and disabled strategies.
  - `is_strategy_disabled` (Method): Evaluates whether a strategy is disabled for new entry orders (case-insensitive).
- `AccountConfig` (Class): Account limits, margins, and cushion thresholds.
- `TelegramConfig` (Class): Telegram credentials and target chat settings.
- `FuturesConfig` (Class): Configuration for automatic signal transformation into CME futures.
  - `is_strategy_enabled` (Method): Evaluates whether a strategy is permitted to transform into futures, supporting wildcard declarations.
  - `get_margin_requirement` (Method): Returns the configured margin cash buffer for a future symbol.
  - `get_multiplier` (Method): Returns the contract point multiplier for a future symbol (e.g. MES=5.0, MNQ=2.0).
- `FlexQueryConfig` (Class): Configuration for Interactive Brokers Flex Query web service synchronization.
- `Config` (Class): Parent configuration object nesting TWS, App, Account, Telegram, Futures, and Flex Query configs.
- `load_env` (Function): Loads environment variables from the given environment path.
- `load_config` (Function): Parses and constructs the type-safe configuration object.

### 4.2 Module: `app.core.db`
- `get_db` (Function): Initializes and returns a SQLite connection in WAL mode.
- `verify_db_integrity` (Function): Runs SQLite integrity checks on the database file.
- `run_migrations` (Function): Executes SQLite schema migrations.
- `transaction` (Function): Async context manager for database transactions.
- `run_db_backup` (Function): Performs database backup using `VACUUM INTO`.

### 4.3 Module: `app.core.logging_setup`
- `clean_ib_async_warnings_processor` (Function): Standardizes warnings from the `ib_async` library.
- `configure_logging` (Function): Sets up structured logger output.

### 4.4 Module: `app.core.models`
- `decimal_from_db` (Function): Safely extracts Decimal values from DB row representation.
- `parse_positive_decimal` (Function): Converts a value to Decimal if it represents a positive number (> 0), else returns None.
- `OrderRow` (Class): Relational structure representing an active IBKR order state.
- `order_row_from_db_row` (Function): Maps a DB mapping row to an `OrderRow` instance.
- `ExecutionRow` (Class): Relational structure representing individual transaction execution fills.
- `SettlementRow` (Class): Relational structure for calculated trade group settlements.
- `CashLedgerRow` (Class): Relational structure representing an entry in the cash_ledger table.
- `cash_ledger_row_from_db_row` (Function): Maps a DB mapping row to a CashLedgerRow instance.
- `SettledTradeAllInRow` (Class): Relational structure representing combined execution settlement and allocated cash ledger adjustments.
- `settled_trade_all_in_from_db_row` (Function): Maps a DB mapping row from v_trade_settlement_all_in to a SettledTradeAllInRow instance.

### 4.5 Module: `app.services.alert_watcher`
- `DeadOrderMarketSession` (Class): Immutable parameter container encapsulating market session timestamps, timezone, and threshold limits for dead order evaluation.
- `order_status_sync_loop` (Function): Continuous task to synchronize order statuses.
- `check_dead_orders` (Function): Periodically checks for unresponsive orders.
- `check_high_slippage` (Function): Compares actual fills against targets for slippage warnings.
- `check_archived_error_files` (Function): Periodically scans archive directory for error files.
- `check_hanging_orders` (Function): Periodically checks for orders lingering in Created status.
- `check_unconfirmed_submitted_orders` (Function): Runs 24/7 on trading days (Mon-Fri) to alert on Submitted orders lacking IBKR server acknowledgement (`perm_id = 0` or `NULL`).
- `AlertState` (Class): Manages reported order and group identifiers to prevent duplicate alerts.
  - `is_order_reported` (Method)
  - `mark_order_reported` (Method)
  - `is_group_reported` (Method)
  - `mark_group_reported` (Method)
  - `is_file_reported` (Method)
  - `mark_file_reported` (Method)
  - `is_hanging_order_reported` (Method)
  - `mark_hanging_order_reported` (Method)
  - `get_or_set_hanging_first_seen` (Method)
  - `prune_hanging_orders` (Method)
  - `is_unconfirmed_order_reported` (Method)
  - `mark_unconfirmed_order_reported` (Method)
  - `prune_unconfirmed_orders` (Method)

### 4.6 Module: `app.services.csv_reader`
- `validate_group` (Function): Asserts bracket consistency and validity of leg rows.
- `load_csv` (Function): Reads and parses input targets into lists of leg rows.

### 4.7 Module: `app.services.importer`
- `AccountBalanceMetrics` (Class): Dataclass encapsulating cash, margin, and liquidation values.
- `BatchCashBudget` (Class): Dataclass managing remaining qualifying futures cash across batch CSV trade groups under BaFin rules.
- `run_csv_import` (Function): Orchestrates directory polling and loading of new CSV targets.
- `resolve_account_id` (Function): Queries TWS to determine the default target account ID.
- `fetch_account_balance_metrics` (Function): Fetches real-time account data from IBKR.
- `get_next_temp_id` (Function): Queries DB to increment temporary execution sequence.

### 4.8 Module: `app.services.notifier`
- `BracketOrderDict` (Class): TypedDict representing order details for bracket or OCA submissions.
- `DailySummaryReport` (Class): Immutable parameter container encapsulating EOD summary metrics.
- `build_tree_message` (Function): Formats standardized Telegram tree messages with box-drawing glyphs, strictly separating structure from content.
- `AsyncTelegramRateLimiter` (Class): Implements message throttling for the Telegram API.
  - `wait` (Method)
- `TelegramNotifier` (Class): High-level Telegram notification service.
  - `is_active` (Property)
  - `send_message` (Method)
  - `send_interactive_reconnect_alert` (Method)
  - `answer_callback_query` (Method)
  - `send_system_status` (Method)
  - `send_order_filled` (Method)
  - `send_order_failed` (Method)
  - `send_loc_execution_anomaly` (Method)
  - `send_importer_info` (Method)
  - `send_bracket_order_submitted` (Method)
  - `send_margin_limit_exceeded` (Method)
  - `send_high_margin_usage_warning` (Method)
  - `send_unassigned_position_recovered` (Method)
  - `send_external_liquidation_alert` (Method)
  - `send_broker_connection_status` (Method)
  - `send_read_only_alert` (Method)
  - `send_archived_error_alert` (Method)
  - `send_daily_summary` (Method)
  - `send_flex_reconciliation_summary` (Method)

### 4.9 Module: `app.services.container_manager`
- `ContainerStatusReport` (Class): Dataclass encapsulating container execution and health status.
- `DockerContainerManager` (Class): Manages container lifecycle via Docker Unix socket.
  - `is_available` (Method): Checks if the Docker socket exists and is accessible.
  - `restart_container` (Method): Triggers an asynchronous container restart.
  - `get_container_status` (Method): Queries container execution state and health via Docker Engine API.

### 4.10 Module: `app.services.telegram_bot`
- `TelegramCommandListener` (Class): Long-polling bot listener for user commands and inline buttons.
  - `is_active` (Property): Checks whether Telegram commands are enabled and configured.
  - `start_polling` (Method): Starts the background polling loop.
  - `stop_polling` (Method): Signals the polling loop to stop.

### 4.11 Module: `app.trading.callbacks`
- `UnassignedExecutionDetails` (Class): TypedDict encapsulating extracted contract and execution attributes of an unassigned fill.
- `register_all` (Function/Method): Binds TwsCallbacksManager event handlers to TWS.
- `on_connected` (Function/Method): Callback invoked when the socket connects to Gateway, resetting broker connection status to active.
- `is_broker_connected` (Property): Indicates whether the WAN connection between TWS/Gateway and IBKR broker servers is active.
- `broker_disconnected_since` (Property): UTC timestamp marking the start of an active broker WAN outage (or `None` when connected).
- `broker_connected_event` (Property): Asyncio event synchronously cleared on Error 1100/2110 and set on reconnect/Error 1101/1102.
- `on_order_status` (Function/Method): Callback invoked when order states transition.
- `on_exec_details` (Function/Method): Callback for trade execution details.
- `on_commission_report` (Function/Method): Callback handling trade commission details.
- `on_error` (Function/Method): Dispatches TWS connection/request errors.
- `on_disconnected` (Function/Method): Handles disconnection events from the Gateway.
- `extract_unassigned_execution_details` (Function): Extracts complete contract and execution attributes from unassigned TWS fill objects.
- `handle_unassigned_execution` (Function): Logs detailed warnings for execution events not matching any local order in SQLite.
- `is_disconnect_inactive_status` (Function): Pure check determining whether an `Inactive` TWS status is caused by a broker/socket disconnect and must not cancel open orders.
- `is_loc_anomaly_check_warranted` (Function): Pure evaluation checking if a cancelled LOC order warrants an anomaly check based on bracket role, entry fill state, and sibling exit fills.


### 4.12 Module: `app.trading.error_codes`
- `ErrorClass` (Class): Enumeration classifying IBKR error severity.
- `classify_error_code` (Function): Categorizes error codes into actionable retry/fail classes.
- `is_read_only_error` (Function): Evaluates whether a TWS error code or message indicates that the API interface is in Read-Only mode.
- `is_short_locate_error` (Function): Evaluates whether a TWS error code or message indicates a short-locate or hard-to-borrow rejection (e.g. Error 201 no shares available to short).
- `register_short_locate_rejection` (Function): Registers an order ID rejected due to short-locate/HTB unavailability so daily CSV archiving preserves `.bak`.
- `consume_short_locate_rejections` (Function): Consumes and returns registered short-locate rejected order IDs for a processed batch.
- `is_reauthorization_error` (Function): Evaluates whether a TWS error code or message indicates a 2FA/token reauthorization requirement in the Client Portal.
- `is_pre_market_hold_notice` (Function): Checks whether an error code, message or whyHeld indicates a pre-market order hold notice (399/2109).
- `is_trade_pre_market_held` (Function): Evaluates whether an ib_async Trade is held pre-market without real fatal errors.
- `is_market_closed_for_symbol` (Function): Checks if regular trading hours have ended for a given symbol (e.g., 17:30 Berlin for Xetra or 16:00 New York for US equities).

### 4.13 Module: `app.trading.order_builder`
- `normalize_symbol` (Function): Normalizes asset symbols by stripping exchange suffixes (e.g., `.DE`).
- `normalize_routing_exchange` (Function): Normalizes the exchange to the appropriate IBKR routing target ('SMART' for stocks, specified or 'CME' for futures).
- `symbols_match` (Function): Robustly verifies whether two symbols match after normalization.
- `make_stock_contract` (Function): Instantiates Stock contract structures for TWS.
- `make_future_contract` (Function): Instantiates Future contract structures for CME (e.g., MNQ, MES).
- `make_contract_by_type` (Function): Dynamically creates either a Stock or Future contract based on symbol, sec_type, and exchange.
- `make_contract_for_order` (Function): Dynamically creates either a Stock or Future contract based on OrderRow.
- `get_tick_size` (Function): Returns minimum tick movement of given stock asset.
- `round_to_tick` (Function): Snaps limit prices to valid tick offsets.
- `build_order` (Function): Constructs raw `Order` models with stop/limit brackets or conditional parameters.
- `extract_transmitted_price` (Function): Extracts actual tick-rounded price from a constructed `Order`.
- `get_underlying_etf_info` (Function): Resolves the underlying ETF symbol and IBKR contract ID for a given CME future contract symbol.
- `get_contract_multiplier` (Function): Returns the contract multiplier for an instrument (1.0 for equities, point value for futures like MES=5.0, MNQ=2.0).
- `apply_conditioned_future_order` (Function): Configures execution timing and underlying ETF price conditions on CME future orders.
- `should_apply_loc_gtd` (Function): Evaluates whether an LMT child order must expire via GTD due to a sibling LOC/MOC order.
- `compute_loc_gtd_cutoff` (Function): Calculates and formats the market-specific GTD expiry timestamp (15:48 US/Eastern or 17:18 Europe/Berlin).
- `is_past_loc_gtd_cutoff` (Function): Checks if the current time has reached or passed the GTD cutoff window for a symbol.

### 4.14 Module: `app.trading.future_resolver`
- `calculate_days_to_expiration` (Function): Calculates calendar days remaining until future contract expiration date.
- `resolve_active_future_contract` (Function): Dynamically resolves the active CME future contract with highest volume, strictly filtering out contracts with less than the configured minimum days to expiration.

### 4.15 Module: `app.trading.recovery`
- `ExternalExitResolution` (Class): Immutable dataclass encapsulating verified exit VWAP price, commissions, and verification status for external position closes.
- `should_requeue_unconfirmed_order` (Function): Pure check determining whether a Submitted order without `perm_id` missing from TWS has exceeded the 30s grace period for re-transmission.
- `run_recovery` (Function): Restores system database matching gateway states using live `reqOpenOrdersAsync()` responses.
- `fetch_active_orders` (Function): Requests outstanding execution brackets.
- `fetch_completed_orders` (Function): Fetches finalized bracket details.
- `fetch_executions` (Function): Asynchronously fetches available execution fills from TWS (`reqExecutionsAsync`).
- `reconcile_broker_positions` (Function): Reconciles live IBKR positions with local database, auto-recovering unassigned positions and external closes (deferring settlement to Flex Query when no verified TWS fill exists).


### 4.16 Module: `app.trading.retry`
- `handle_retriable_error` (Function): Processes transitory order errors for rescheduling.

### 4.17 Module: `app.trading.settlement`
- `trigger_settlement` (Function): Evaluates completed execution lists to write final logs.
- `get_settlement_lock` (Function): Obtains execution lock for a trade group.
- `cleanup_settlement_lock` (Function): Releases execution lock for a trade group.
- `ExecutionTuple` (Class): Encapsulates individual execution details.
- `SettlementInput` (Class): Aggregated variables passed to calculations.
- `SettlementOutput` (Class): Summary variables calculated for DB storage.
- `calculate_settlement` (Function): Resolves net price, profit, and commissions.
- `settle_trade_group` (Function): Computes VWAP, slippage, and net PnL, persists settlement to SQLite, and sends Telegram alert.

### 4.18 Module: `app.trading.worker`
- `WorkerExecutionContext` (Class): Immutable parameter container encapsulating database, TWS client, notifier, and configuration dependencies.
- `should_abort_unconfirmed_submission` (Function): Pure check determining whether a transmitted order remained unconfirmed (`PendingSubmit`, `perm_id=0`) during a broker WAN outage.
- `execution_worker` (Function): Asynchronous background consumer service processing trade group placement requests from the queue (gated on both socket and broker WAN connectivity).
- `process_trade_group` (Function): Core worker loop evaluating a single trade group sequence.
- `handle_reauthorization_wait` (Function): Pauses order execution upon a token/reauthorization requirement, performs periodic What-If probes, sends Telegram alerts, and cancels expired orders upon market close.
- `get_live_position_quantity` (Function): Queries live broker position quantity for a specific account and symbol.

### 4.19 Module: `app.services.account_metrics`
- `AccountMetricsSnapshot` (Class): Encapsulates equity, margin requirements, cushion, and cash.
- `save_account_metrics` (Function): Persists an account metrics snapshot atomically into SQLite.
- `get_latest_account_metrics` (Function): Queries the latest account metrics snapshot from SQLite.
- `sync_and_save_account_metrics` (Function): Fetches account balance metrics from IBKR and saves them to SQLite.

### 4.20 Module: `app.main`
- `TradingSystemOrchestrator` (Class): Core system loop coordinator and scheduler.
  - `create_database_connection` (Method)
  - `trigger_settlement_callback` (Method)
  - `update_account_metrics_callback` (Method)
  - `handle_retriable_error_callback` (Method)
  - `run_recovery_callback` (Method)
  - `run_reconnect_callback` (Method)
  - `manual_reconnect_trigger` (Method)
  - `provide_status_report` (Method)
  - `run_flex_sync_callback` (Method)
  - `start_background_tasks` (Method)
  - `graceful_shutdown` (Method)
  - `heartbeat_loop` (Method)
  - `database_backup_loop` (Method)
  - `flex_query_sync_loop` (Method)
- `should_escalate_wan_outage` (Function): Pure evaluation determining whether a sustained IBKR WAN outage during Mon–Fri 06:30–22:30 Europe/Berlin should trigger an interactive restart alert.
- `signal_handler` (Function): Receives OS signals for cleanup.
- `connect_to_tws` (Function): Establishes gateway network socket connection.

### 4.21 Module: `app.cli.status`
- `AccountMetricsReport` (Class): Encapsulates account and margin figures for CLI display.
- `SystemStatusReport` (Class): Aggregates runtime system, file, and database statistics.
- `generate_system_status_report` (Function): Collects and aggregates database and filesystem states.
- `format_status_report` (Function): Formats the status report into human-readable console text.
- `main` (Function): CLI entrypoint executing status checks.

### 4.22 Module: `app.services.flex_query.models`
- `FlexTradeFeeRecord` (Class): Dataclass encapsulating unbundled execution fee records.
- `FlexTradeRecord` (Class): Dataclass encapsulating executed trade transaction records parsed from the Trades section.
- `FlexBorrowFeeRecord` (Class): Dataclass encapsulating daily hard-to-borrow short fee records.
- `FlexDividendAccrualRecord` (Class): Dataclass encapsulating open dividend accrual records.
- `FlexCashTransactionRecord` (Class): Dataclass encapsulating cash transaction records.
- `ParsedFlexStatement` (Class): Dataclass encapsulating parsed Flex Query statements.

### 4.23 Module: `app.services.flex_query.parser`
- `to_decimal` (Function): Deterministically converts strings or numeric types to Decimal.
- `parse_ibkr_date` (Function): Normalizes IBKR date strings into ISO YYYY-MM-DD.
- `generate_external_reference_id` (Function): Generates deterministic SHA-256 idempotency hash.
- `parse_flex_xml` (Function): Parses IBKR Flex Statement XML into ParsedFlexStatement.

### 4.24 Module: `app.services.flex_query.matcher`
- `HistoricalTradeContext` (Class): Context container of historical trades for matching.
- `ExistingExecutionFingerprint` (Class): Immutable execution fingerprint for ID-independent deduplication of broker fills.
- `FlexTradeReconciliationAction` (Class): Encapsulates reconciliation evaluation for an individual Flex trade record.
- `match_flex_statement` (Function): Pure matcher mapping statement records to CashLedgerRow instances.
- `match_flex_trades` (Function): Pure matcher evaluating Flex trade records against local trade contexts and executions.

### 4.25 Module: `app.services.flex_query.client`
- `FlexQueryError` (Class): Base exception for Flex Query errors.
- `FlexQueryAuthError` (Class): Exception for authentication/token failures.
- `FlexQueryRateLimitError` (Class): Exception for rate limiting.
- `FlexQueryTimeoutError` (Class): Exception for statement generation timeouts.
- `FlexQueryServiceError` (Class): Exception for server or protocol errors.
- `FlexWebServiceClient` (Class): Async client for IBKR Flex Query Web Service API.
  - `request_reference_code` (Method): Submits SendRequest and extracts ReferenceCode.
  - `fetch_statement_xml` (Method): Polls GetStatement with backoff and fetches XML.
  - `fetch_statement` (Method): High-level orchestrator fetching statement XML end-to-end.

### 4.26 Module: `app.services.flex_query.service`
- `ReconciliationReport` (Class): Dataclass encapsulating reconciliation statistics and totals.
- `FlexReconciliationService` (Class): Service orchestrating database reconciliation of Flex Statements.
  - `fetch_historical_trades` (Method): Queries historical trade contexts from SQLite.
  - `reconcile_trades` (Method): Reconciles broker trades against local orders/executions and auto-settles missing exit fills.
  - `reconcile_from_xml` (Method): Ingests statement XML, persists cash ledger entries, and reconciles trade executions.
  - `sync_and_reconcile` (Method): Fetches statement via client and executes reconciliation.

### 4.27 Module: `app.cli.flex_sync`
- `format_flex_sync_report` (Function): Formats reconciliation report for console output.
- `run_flex_sync` (Function): Runs sync pipeline from file or web service.
- `main` (Function): CLI entrypoint for flex query synchronization.

### 4.28 Module: `app.core.market_hours`
- `MarketSessionSchedule` (Class): Immutable dataclass representing a market's daily RTH open/close, early-close, and holiday state.
- `MarketScheduleProvider` (Class): Protocol abstraction for retrieving daily market session schedules (DIP).
- `get_market_timezone` (Function): Resolves the authoritative exchange timezone (`Europe/Berlin` for `.DE` symbols, otherwise `America/New_York`).
- `get_market_key_for_symbol` (Function): Maps a symbol and security type to its canonical market anchor (`US_EQUITY`, `CME_EQUITY_INDEX`, or `XETRA`).
- `get_timezone_for_market` (Function): Returns the canonical IANA timezone for a `MarketKey`.
- `localize_market_time` (Function): Localizes a `datetime` (or current clock time if `None`) into the symbol's exchange timezone.
- `normalize_ibkr_timezone` (Function): Purely normalizes IBKR `timeZoneId` strings to IANA `ZoneInfo` objects without side effects.
- `get_deterministic_us_early_close` (Function): Pure calendar rule returning `13:00` US/Eastern for the 3 recurring US half-days (July 3, Black Friday, Dec 24).
- `get_default_market_session` (Function): Constructs the deterministic default `MarketSessionSchedule` including the US early-close guard.
- `parse_ibkr_liquid_hours` (Function): Pure parser extracting daily RTH open/close or `CLOSED` status from IBKR `liquidHours`.
- `merge_ibkr_with_early_close_guard` (Function): Combines IBKR schedule data with the deterministic early-close safety net (`min(ibkr_close, guard_close)`).
- `combine_future_effective_schedule` (Function): Computes the effective CME future close as `min(us_etf_close_central, cme_close_central)`.
- `get_future_moc_activation_datetime` (Function): Computes the Future MOC/LOC activation time (`rth_close - 1 min` in `America/Chicago`).
- `get_loc_gtd_cutoff_datetime` (Function): Computes the STK LMT-GTD cutoff (`rth_close - 12 min`).
- `get_eod_suppression_cutoff_datetime` (Function): Computes the EOD cancellation suppression and LOC anomaly window (`rth_close - 15 min`).

### 4.29 Module: `app.services.market_schedule`
- `MarketScheduleService` (Class): Imperative Shell service querying IBKR `reqContractDetailsAsync` once per market and trading day, caching schedules, and dispatching Telegram alerts on early-close or holiday sessions.
  - `warmup_today` (Method): Preloads daily schedules for `US_EQUITY` and `CME_EQUITY_INDEX` (leaving `XETRA` strictly lazy).
  - `get_schedule` (Method): Fetches or returns the cached `MarketSessionSchedule` for a given market and date.
  - `get_effective_schedule_for_order` (Method): Resolves the effective schedule for an order (combining US ETF and CME closes for `FUT`).
  - `get_cached_schedule` (Method): Non-blocking synchronous cache lookup for TWS callbacks.

