# TradeManager: Low-Level Technical Specification

This document details the database schemas, CSV interface layouts, internal data structures, state machine transitions, and error management rules.

---

## 1. Database Schema

All database models reside in the local SQLite database at `data/trading.db`, operating in **WAL mode** with foreign key constraint checks enabled (`PRAGMA foreign_keys = ON`).

### 1.1 Schema Version Table (`schema_version`)
Stores schema migrations history.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `version` | `INTEGER` | `PRIMARY KEY` | Incremental integer representing migration level. |
| `applied_at` | `TIMESTAMP` | `DEFAULT CURRENT_TIMESTAMP` | Date and time when the schema migration was applied. |

### 1.2 Orders Table (`orders`)
Records intended and submitted orders.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `order_id` | `INTEGER` | `PRIMARY KEY` | TWS-assigned order ID (negative integers represent local temp IDs). |
| `perm_id` | `INTEGER` | `NULLABLE`, `UNIQUE` (partial index) | Permanent unique TWS ID once the order executes or gets confirmed. |
| `parent_id` | `INTEGER` | `NULLABLE`, `FOREIGN KEY` | Reference to parent `order_id` (`ENTRY` order) with cascade updates. |
| `trade_group_id` | `TEXT` | `NOT NULL` | Group key connecting bracket orders (e.g. entry, target, stop). |
| `account_id` | `TEXT` | `NOT NULL` | The target Interactive Brokers brokerage account. |
| `bracket_role` | `TEXT` | `CHECK IN ('ENTRY', 'SL', 'TP', 'EXIT')` | Structural role of the order in the trade group bracket. |
| `symbol` | `TEXT` | `NOT NULL` | Ticker symbol of the equity asset (e.g. AAPL). |
| `sec_type` | `TEXT` | `CHECK IN ('STK', 'FUT')` | Asset class; equities ('STK') and index futures ('FUT') supported. |
| `exchange` | `TEXT` | `NOT NULL`, `CHECK (length(exchange) >= 2)` | Order routing target (e.g. SMART for stocks, CME for futures) or execution exchange. |
| `action` | `TEXT` | `CHECK IN ('BUY', 'SELL')` | The trade direction side. |
| `quantity` | `INTEGER` | `NOT NULL`, `CHECK (quantity > 0)` | Scaled quantity of shares to trade. |
| `order_type` | `TEXT` | `NOT NULL` | Order type class (e.g., LMT, STP, MKT, MOC). |
| `target_price` | `REAL`/`TEXT` | `NULLABLE` | Limit/Stop price. Mandatory if type is LMT or STP (stored as stringified `Decimal`). |
| `tif` | `TEXT` | `DEFAULT 'GTC'` | Time-In-Force (e.g., DAY, GTC, GTD). Dynamically overridden to 'GTD' for LMT child exits paired with LOC/MOC siblings. |
| `strategy_name` | `TEXT` | `NULLABLE` | Name of the generating trading logic/strategy. |
| `status` | `TEXT` | `CHECK IN ('Created', ...)` | Order lifecycle state. |
| `retry_count` | `INTEGER` | `DEFAULT 0` | Current counter of transmission retries. |
| `transmitted_at` | `TIMESTAMP` | `NULLABLE` | Timestamp when successfully sent to TWS. |

* **Constraints & Indexes**:
  * `idx_orders_active_unique`: Unique partial index on `(account_id, trade_group_id, bracket_role, order_type) WHERE status IN ('Created', 'Submitted', 'PreSubmitted')` — prevents duplicate open intents while permitting historical terminal records (`Filled`, `Cancelled`, `Error`).
  * `FOREIGN KEY (parent_id) REFERENCES orders (order_id) ON UPDATE CASCADE ON DELETE SET NULL`
  * `idx_orders_perm_id`: Unique partial index on `perm_id` WHERE `perm_id IS NOT NULL AND perm_id != 0`.
  * `idx_orders_trade_group`: Index on `trade_group_id`.
  * `idx_orders_status`: Index on `status`.

### 1.3 Executions Table (`executions`)
Tracks transaction details reported from TWS callbacks.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `exec_id` | `TEXT` | `PRIMARY KEY` | TWS execution ID (uniquely identifies a partial fill). |
| `order_id` | `INTEGER` | `NOT NULL`, `FOREIGN KEY` | Reference to corresponding order row in database. |
| `price` | `REAL`/`TEXT` | `NOT NULL` | Trade fill execution price (stored as stringified `Decimal`). |
| `qty` | `REAL`/`TEXT` | `NOT NULL` | Number of shares filled in this transaction (stored as stringified `Decimal`). |
| `commission` | `REAL`/`TEXT` | `NULLABLE` | Trade commission fee (stored as stringified `Decimal`, populated by commission callback). |
| `currency` | `TEXT` | `NULLABLE` | Execution currency (e.g., USD). |
| `executed_at` | `TIMESTAMP` | `NULLABLE` | Timestamp when the execution event occurred. |

* **Indexes**:
  * `idx_executions_order_id`: Index on `order_id`.

### 1.4 Trades Settlement Table (`trades_settlement`)
Aggregates and persists final trade results.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `account_id` | `TEXT` | `NOT NULL` | Brokerage account ID. |
| `trade_group_id` | `TEXT` | `NOT NULL` | Group key connecting the entry and exit legs. |
| `avg_entry_price` | `REAL`/`TEXT` | `NOT NULL` | Calculated average VWAP entry price across execution parts (stored as stringified `Decimal`). |
| `avg_exit_price` | `REAL`/`TEXT` | `NOT NULL` | Calculated average VWAP exit price across execution parts (stored as stringified `Decimal`). |
| `price_diff_slippage`| `REAL`/`TEXT` | `NOT NULL` | Difference between intended target price and executed price (stored as stringified `Decimal`). |
| `total_commissions` | `REAL`/`TEXT` | `NOT NULL` | Sum of commissions from all linked executions (stored as stringified `Decimal`). |
| `net_pnl` | `REAL`/`TEXT` | `NOT NULL` | Profit or Loss calculated directionally as `Direction * (Exit Price - Entry Price) * Qty * Multiplier - Fees` (`+1` Long, `-1` Short; stored as stringified `Decimal`). |
| `settled_at` | `TIMESTAMP` | `DEFAULT CURRENT_TIMESTAMP` | Timestamp indicating when settlement calculations finalized. |

* **Constraints**:
  * `PRIMARY KEY (account_id, trade_group_id)`

### 1.5 Account Metrics Table (`account_metrics`)
Stores the latest snapshot of account balance metrics, margin usage, and cushion.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `account_id` | `TEXT` | `PRIMARY KEY` | Brokerage account ID. |
| `net_liquidation` | `REAL` | `NOT NULL` | Total account equity (Net Liquidation Value). |
| `total_cash_value` | `REAL` | `NOT NULL` | Total cash balance across currencies. |
| `available_funds` | `REAL` | `NOT NULL` | Available margin funds for trading. |
| `maint_margin_req` | `REAL` | `NOT NULL` | Current maintenance margin requirement. |
| `cushion_pct` | `REAL` | `NOT NULL` | Account margin cushion percentage (0-100%). |
| `buying_power` | `REAL` | `NOT NULL` | Purchasing power under account leverage rules. |
| `updated_at` | `TIMESTAMP` | `DEFAULT CURRENT_TIMESTAMP` | Timestamp of last metric synchronization. |

### 1.6 Cash Ledger Table (`cash_ledger`)
Tracks secondary trade costs (borrow fees, unbundled commission parts), dividends, taxes, interest, and account expenses.

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `ledger_id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Internal unique ledger journal sequence ID. |
| `account_id` | `TEXT` | `NOT NULL` | Brokerage account ID. |
| `trade_group_id` | `TEXT` | `NULLABLE` | Optional group key connecting adjustment to a specific trade. |
| `symbol` | `TEXT` | `NULLABLE` | Financial instrument symbol (if applicable). |
| `category` | `TEXT` | `CHECK IN ('COMMISSION', 'EXCHANGE_FEE', 'CLEARING_FEE', 'REGULATORY_FEE', 'BORROW_FEE', 'DIVIDEND', 'WITHHOLDING_TAX', 'PAYMENT_IN_LIEU', 'INTEREST_DEBIT', 'INTEREST_CREDIT', 'SYEP_INCOME', 'MARKET_DATA', 'OTHER_FEE')` | Ledger expense/income category classification. |
| `description` | `TEXT` | `NOT NULL` | Human-readable transaction description from broker. |
| `amount` | `REAL`/`TEXT` | `NOT NULL` | Transaction amount in original currency (stored as stringified `Decimal`). |
| `currency` | `TEXT` | `DEFAULT 'USD'` | Currency code of transaction amount. |
| `fx_rate_to_base`| `REAL`/`TEXT` | `DEFAULT '1.0'` | FX multiplier to convert transaction amount into account base currency. |
| `amount_in_base` | `REAL`/`TEXT` | `NOT NULL` | Normalized amount in account base currency (stored as stringified `Decimal`). |
| `status` | `TEXT` | `CHECK IN ('PENDING', 'SETTLED', 'CANCELLED')` | Settlement status of entry. |
| `effective_date` | `DATE` | `NOT NULL` | Date when the expense/accrual occurred. |
| `settled_date` | `DATE` | `NULLABLE` | Date when the transaction settled to cash. |
| `source` | `TEXT` | `CHECK IN ('REALTIME_CALLBACK', 'FLEX_QUERY')` | Data origin source. |
| `external_reference_id` | `TEXT` | `NOT NULL` | Deterministic SHA-256 idempotency hash preventing duplicate bookings. |
| `created_at` | `TIMESTAMP` | `DEFAULT CURRENT_TIMESTAMP` | Journal entry creation timestamp. |

* **Constraints & Indexes**:
  * `UNIQUE (account_id, external_reference_id, category, status)`
  * `idx_ledger_group`: Index on `(account_id, trade_group_id)`.
  * `idx_ledger_date`: Index on `effective_date`.
  * `idx_ledger_status`: Index on `status`.
* **Invariante**: Reine Eigenkapital-Transfers (Einzahlungen/Auszahlungen wie `CASH RECEIPTS / ELECTRONIC FUND TRANSFERS`, Deposits, Withdrawals) sind keine Handelskosten oder Betriebsausgaben und werden beim Flex-Query-Import strikt ignoriert (keine Speicherung im `cash_ledger`).

### 1.7 All-In Trade Settlement View (`v_trade_settlement_all_in`)
Dynamically aggregates core execution settlement results from `trades_settlement` with allocated secondary costs from `cash_ledger`:
* `trading_commissions`: Execution commission from order fills.
* `reg_fees`: Allocated SEC Section 31 and FINRA TAF regulatory fees.
* `borrow_fees`: Hard-to-borrow fees accrued during short holding periods.
* `net_dividends`: Gross dividends minus withholding taxes plus payments in lieu.
* `syep_income`: Yield enhancement program income on lent shares.
* `all_in_net_pnl`: Real economic PnL combining trading PnL with all secondary revenues and costs.
* `has_adjustments`: Boolean indicator (1 or 0) whether any ledger entries exist for the trade group.

---

## 2. CSV Interface Specification

Daily files must follow the pattern `orders_YYYY_MM_DD.csv` and use UTF-8-sig encoding.

> **Full Interface Contract:** The exhaustive standalone interface specification for upstream signal generators (e.g. TradingView ETL) is maintained at [doc/csv_interface.md](file:///Users/produktmanagement/Python/github/TradeManager/doc/csv_interface.md).

### 2.1 CSV Fields Contract

| Variable Name | Data Type | Validation Rules | Description |
| :--- | :--- | :--- | :--- |
| `trade_group_id` | `TEXT` | `NOT NULL`, max length 64 | Unique ID linking ENTRY and exit orders of a trade setup. |
| `bracket_role` | `TEXT` | `IN ('ENTRY', 'SL', 'TP', 'EXIT')` | Bracket execution classification role. Case-insensitive. |
| `symbol` | `TEXT` | `NOT NULL`, uppercase letters | Asset symbol representing target trade instrument. |
| `sec_type` | `TEXT` | `CHECK = 'STK'` | Asset type in CSV; must match 'STK' (Equities). Mapped US ETF assets (e.g. QQQ -> MNQ, SPY -> MES) are automatically transformed to 'FUT' internally. |
| `exchange` | `TEXT` | `CHECK = 'SMART'` | Trading exchange target; must match 'SMART'. |
| `account_id` | `TEXT` | `NOT NULL` | Associated Interactive Brokers account identifier. |
| `action` | `TEXT` | `IN ('BUY', 'SELL')` | Buying or selling trading side. Case-insensitive. |
| `quantity` | `INTEGER` | `NOT NULL`, `quantity > 0` | Target amount of shares proposed to trade (scaled by sizing engine). |
| `order_type` | `TEXT` | `IN ('LMT', 'STP', 'MKT', 'MOC')` | Execution trigger style (Limit, Stop, Market, Market-on-Close). |
| `target_price` | `Decimal` | `Positive if LMT/STP`, `Empty if MKT/MOC` | Reference limit or trigger activation price boundary. |
| `tif` | `TEXT` | `IN ('DAY', 'GTC', 'OPG')`, `Default: 'GTC'` | Order validity duration instruction (Time-In-Force). |
| `strategy_name` | `TEXT` | `Optional` | Strategy system classification key name (e.g. 'Momentum', 'BounceBandit', 'IkarusFade'). |
| `currency` | `TEXT` | `Optional`, empty or 3-letter ISO | Optional settlement/contract currency (e.g. 'USD', 'EUR'); empty defaults to USD (or EUR for `.DE`). |

### 2.2 Time Format Contract
Datetime variables are formatted as **ISO-8601 strings with timezone offset**:
* Syntax Pattern: `YYYY-MM-DDTHH:MM:SS±HH:MM`
* Example: `2026-07-07T13:21:02+02:00`

### 2.3 Daily File Processing & Archiving Lifecycle
When a daily order CSV (`orders_YYYY_MM_DD.csv`) is detected:
1. File is parsed, sized, and upserted into SQLite (`orders.status = 'Created'`), and group IDs are enqueued.
2. Importer halts archiving until execution worker processes all groups (`await queue.join()`).
3. If all orders in the batch are successfully processed without cancellation or error: file is moved to `archive/orders_YYYY_MM_DD.csv.bak`.
4. If any order in the batch is marked `Cancelled` (e.g., reauthorization timed out at market close) or `Error`: file is moved to `archive/orders_YYYY_MM_DD.csv.err`. Standalone EXIT orders for trade groups already settled (e.g., externally liquidated) and individual short-locate/HTB rejections (Error 201) are gracefully excluded from `.err` archiving (remaining `.bak`).

---

## 3. Internal Python Data Structures

Mapping model classes in [app/core/models.py](app/core/models.py) are immutable `@dataclass(frozen=True)` containers.

### 3.1 Dataclass Definitions
- `LegRow`: Direct representation of an imported CSV record row.
- `MarketSessionSchedule`: Immutable daily RTH open/close, early-close, and holiday schedule for a market anchor (`US_EQUITY`, `CME_EQUITY_INDEX`, `XETRA`).
- `BatchCashBudget`: In-memory allocation tracker for qualifying futures cash under BaFin rules.
- `OrderRow`: Database-backed model representing a discrete order leg.
- `ExecutionRow`: Logged record of an executed trade fill received from TWS.
- `SettlementRow`: Final PnL and accounting record computed upon position closure.
- `CashLedgerRow`: Database-backed model representing an entry in `cash_ledger`.
- `SettledTradeAllInRow`: Aggregated all-in trade settlement combining core execution PnL with allocated secondary ledger costs.
- `FlexTradeFeeRecord`: Unbundled execution fee record parsed from Flex Query statement.
- `FlexTradeRecord`: Executed trade fill record parsed from Flex Query Trades section (including `ib_exec_id` and `ib_order_id`).
- `ExistingExecutionFingerprint`: Immutable local fill fingerprint used for ID-independent Flex reconciliation deduplication.
- `FlexTradeReconciliationAction`: In-memory classification of trade reconciliation against local database.
- `FlexBorrowFeeRecord`: Daily hard-to-borrow short fee record parsed from Flex Query statement.
- `FlexDividendAccrualRecord`: Pending dividend accrual record parsed from Flex Query statement.
- `FlexCashTransactionRecord`: Cash transaction record (dividends, interest, withholding taxes, market data) parsed from Flex Query statement.
- `ParsedFlexStatement`: Complete structured container encapsulating all extracted sections of a Flex Query statement XML.

---

## 4. State Machine Transitions

The lifecycle status changes of a trade group's order are stateful and governed by the SQLite database states:

```
                  ┌──────────────┐
                  │   Created    │ (Initially imported)
                  └──────┬───────┘
                         │
                         ├─────────────────────────────────────────┐
                         │                                         ▼ (Reauth market close expire)
                         ▼ (Placed to queue -> Transmit initiated) ┌──────────────┐
                  ┌──────────────┐                         │  Cancelled   │
                  │  Submitted   │                         └──────────────┘
                  └──────┬───────┘
                         │
        ┌────────────────┼────────────────┐
        ▼ (TWS Ack)      ▼ (TWS Cancel)   ▼ (Error/Timeout)
  ┌──────────────┐┌──────────────┐┌──────────────┐
  │ PreSubmitted ││  Cancelled   ││    Error     │ (Fail-Closed)
  └──────┬───────┘└──────────────┘└──────────────┘
         │
         ▼ (TWS Fill Callback)
  ┌──────────────┐
  │    Filled    │ (Triggers Settlement)
  └──────────────┘
```

| Source State | Destination State | Trigger Rule / Conditions |
| :--- | :--- | :--- |
| — | `Created` | Order record is parsed, downscaled successfully, and written to database. |
| `Created` | `Submitted` | Queue worker transmits parent/child legs to IBKR socket (first parent exit, then parent entry), or TWS reports `PendingSubmit`. |
| `Created` | `Cancelled` | Reauthorization/token wait loop reaches regular trading hours close without user approval in Client Portal. Remaining group orders expire. |
| `Submitted` | `Created` | Order remains unconfirmed (`perm_id IS NULL OR perm_id = 0`) during a broker WAN outage (`Error 1100/2110`) or is missing from live `reqOpenOrdersAsync()` after the 30-second grace period (while `retry_count < max_retries`). Automatically re-queued for clean re-transmission. |
| `Submitted` | `PreSubmitted` | Gateway returns receipt acknowledgment event. |
| `Submitted` | `Error` | What-If simulation fails, connection is severed, or API submission returns immediate error. |
| `PreSubmitted`| `Filled` | Order average fill price and size matches requested target amount. Triggers settlement computation. |
| `PreSubmitted`| `Cancelled` | Execution is halted via manual intervention, auto-purge, or TWS error cancellation. |
| `PreSubmitted`| `Error` | Connection disconnect limits exceeded, or Gateway reports failed transmission error. |
| `Submitted` | `Cancelled` | Brokerage cancels the order context before Gateway processing. |
| — | `Filled` | Automatic position reconciliation (`reconcile_broker_positions`) detects an unassigned broker surplus discrepancy (`delta_qty > 0`) and creates a synthetic `ENTRY` order (`strategy_name = NULL`, `trade_group_id = UNASSIGNED_*`) and matching execution ticket. |
| `PreSubmitted` / `Submitted` | `Cancelled` | Automatic position reconciliation detects an external broker deficit (`delta_qty < 0`, e.g. BaFin liquidation). Active child exit orders (`SL`, `TP`, `EXIT`) are cancelled at TWS and marked `Cancelled` in SQLite to prevent accidental short positions. |
| — | `Filled` | Automatic position reconciliation creates a synthetic `EXIT` order and execution ticket for the deficit quantity, resolves exit price, triggers trade settlement, and dispatches high-priority Telegram alert. |

* **Transient States & Invariants**:
  * **`PendingSubmit`**: Mapped dynamically to `Submitted`. Does not regress orders already in `PreSubmitted`.
  * **`PendingCancel`**: Ephemeral in-flight transition state. Acknowledged and logged; `perm_id` updated if missing. Does not overwrite persistent SQLite `status` (preserving CHECK constraint) and does not fire failure alerts.
  * **Status Monotonicity**: Once an order reaches `PreSubmitted`, subsequent delayed `Submitted` or `PendingSubmit` callbacks are ignored and will not regress the order state.
  * **`perm_id` Preservation**: Status updates in callbacks and recovery use `COALESCE(NULLIF(?, 0), perm_id)` so a confirmed `perm_id > 0` can never be overwritten by `0`.
  * **EOD & GTD Cancellation Suppression**: Cancellations occurring within 15 minutes of effective market close (`rth_close - 15 min`, dynamically adjusted on early-close days such as `12:45 US/Eastern` instead of `15:45 US/Eastern`) or after the dynamic GTD cutoff (`rth_close - 12 min`, via `is_past_loc_gtd_cutoff`) are recognized as regular expiration events; error alerts to Telegram are suppressed.


---

## 5. Error Classification & Actions Matrix

Governed by [app/trading/error_codes.py](app/trading/error_codes.py), IBKR API error codes map to system actions.

| Error Class | Associated Codes | System Action / Response |
| :--- | :--- | :--- |
| **`INFO`** | `2100`, `2103`, `2104`, `2105`, `2106`, `2107`, `2108`, `2109`, `2119`, `2157`, `2158`, `2161`, `2182`, `321` (benign parameter validation), `322`, `399`, `10167` | Log warning/info. No execution actions are taken. System execution continues undisturbed. |
| **`RECONNECT`**| `1101`, `1102` | Pause outgoing transmissions. Block queue consumption. Gateway disconnect check logic starts. Resume once connection events clear. |
| **`RETRIABLE`**| `1100`, `1300`, `10148`, `502`, `504`, `162` | Queue worker backs off exponentially. Status reverts to `Created`. Order is queued again for retry (up to max configured retries limit). |
| **`CANCEL`** | `202`, `10147`, `10149`, `10268` | Order marked as `Cancelled` in database. Stop execution of remaining bracket elements if necessary to prevent exposure. |
| **`REAUTH`** | `201` (with token/client portal verification text) | Execution paused. Order kept in `Created`. Retry loop every 30m via What-If simulation. Telegram alert on each attempt. If market closes without reauth, transition to `Cancelled` and archive CSV as `.err`. |
| **`FATAL`** | `321` (when cause indicates Read-Only mode), *All other codes* (default) | Halt order transmission. Mark status as `Error`. Alert administrator immediately via Telegram message (Critical notification with restart button for Read-Only). |

---

## 6. Remote Management & Telegram Control Interface

Governed by [app/services/container_manager.py](app/services/container_manager.py) and [app/services/telegram_bot.py](app/services/telegram_bot.py):

| Component / Action | Implementation Detail | Security & Operational Invariants |
| :--- | :--- | :--- |
| **Telegram Inbound Listener** | `telegram_command_listener` via Telegram Bot API `GET /getUpdates` (Long-Polling `timeout=20`). | **Strict Whitelisting**: Drops and logs any update whose chat ID does not match `TELEGRAM_CHAT_ID`. |
| **Interactive Alert** | `send_interactive_reconnect_alert` with Inline-Keyboard (`[🔄 IBKR Gateway neu starten]`, `callback_data="restart_ibkr"`). | Sent when reconnection attempts reach maximum configured threshold before entering hourly retry backoff. |
| **Docker Container Restart** | `DockerContainerManager` via UNIX domain socket `/var/run/docker.sock` (`POST http://localhost/containers/{name}/restart?t=10`). | **Debounce Invariant**: Enforces a 60-second cooldown between restart attempts to prevent 2FA boot-loops and API flooding. |
| **Immediate Reconnect** | `manual_reconnect_trigger` via `asyncio.Event` (`reconnect_event.set()`). | Awakens the reconnection sleep loop instantly without waiting for the 3600-second backoff timer. |
| **Status Inspection** | `/status` command returns connection health, queue size, open database orders, and Docker socket availability. | Read-only inspection; non-blocking database queries. |
