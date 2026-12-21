# Simple Source Files (.txt / .csv) – Temporary Views

## 1. Purpose and scope

This document describes the delimited source files (pipe-delimited `.txt` and comma-delimited `.csv`) ingested during the TPC-DI Historical Load, and the Spark temporary views created from them by `simple_files_loader.py`.

It is intended for developers working with the reference and transactional source data (trades, dates, statuses, prospects, HR, etc.) when implementing warehouse tables and transformations.

The loader only reads the files and exposes them as temporary views. It does not apply business rules, type conversions or surrogate-key generation — that is the responsibility of the transformation layer.

## 2. How the views are created

For every entry in `HISTORICAL_FILES` in `src/load_source/source_schemas.py`, `load_simple_files()`:

1. Builds the path as `data/sf<scale_factor>/Batch1/<file_name>` (`scale_factor` from `[run]` in `config/config.toml`, or the Airflow run's param).
2. If the file does not exist, logs a **warning** and skips it (e.g. `Account.txt` is configured but absent from Batch 1).
3. Reads the file with `spark.read.csv` using the configured `separator` (`|` for `.txt`, `,` for `.csv`) and `header=false`.
4. Renames the raw `_c0.._cN` columns to the configured `columns` list (`.toDF(*cfg.columns)`).
5. Registers a temporary view named **`stg_` + filename without extension**: `Trade.txt` → `stg_Trade`, `HR.csv` → `stg_HR`.

All columns are exposed as `STRING`.

## 3. View summary

| Temporary view | Source file | Separator | Columns |
|---|---|---|---:|
| `stg_Account` | `Account.txt` | `\|` | 8 |
| `stg_CashTransaction` | `CashTransaction.txt` | `\|` | 4 |
| `stg_DailyMarket` | `DailyMarket.txt` | `\|` | 6 |
| `stg_Date` | `Date.txt` | `\|` | 18 |
| `stg_HoldingHistory` | `HoldingHistory.txt` | `\|` | 4 |
| `stg_Industry` | `Industry.txt` | `\|` | 3 |
| `stg_StatusType` | `StatusType.txt` | `\|` | 2 |
| `stg_TaxRate` | `TaxRate.txt` | `\|` | 3 |
| `stg_Time` | `Time.txt` | `\|` | 10 |
| `stg_TradeHistory` | `TradeHistory.txt` | `\|` | 3 |
| `stg_Trade` | `Trade.txt` | `\|` | 14 |
| `stg_TradeType` | `TradeType.txt` | `\|` | 4 |
| `stg_WatchHistory` | `WatchHistory.txt` | `\|` | 4 |
| `stg_HR` | `HR.csv` | `,` | 9 |
| `stg_Prospect` | `Prospect.csv` | `,` | 22 |

## 4. View schemas

### `stg_Account` — `Account.txt`

| Column | Description |
|---|---|
| `CDC_FLAG` | Change-data-capture flag. |
| `CDC_DSN` | CDC data source name. |
| `CA_ID` | Account identifier. |
| `CA_B_ID` | Broker identifier. |
| `CA_C_ID` | Customer identifier. |
| `CA_NAME` | Account name. |
| `CA_TAX_ST` | Account tax status. |
| `CA_ST_ID` | Account status (FK to `stg_StatusType`). |

### `stg_CashTransaction` — `CashTransaction.txt`

| Column | Description |
|---|---|
| `CT_CA_ID` | Account identifier (FK to `stg_Account`). |
| `CT_DTS` | Transaction timestamp. |
| `CT_AMT` | Transaction amount. |
| `CT_NAME` | Transaction name. |

### `stg_DailyMarket` — `DailyMarket.txt`

| Column | Description |
|---|---|
| `DM_DATE` | Date (FK to `stg_Date`). |
| `DM_S_SYMB` | Security symbol. |
| `DM_CLOSE` | Closing price. |
| `DM_HIGH` | Highest price of the day. |
| `DM_LOW` | Lowest price of the day. |
| `DM_VOL` | Traded volume. |

### `stg_Date` — `Date.txt` (date dimension source)

| Column | Description |
|---|---|
| `SK_DateID` | Surrogate date key. |
| `DateValue` | Calendar date. |
| `DateDesc` | Date description. |
| `CalendarYearID` / `CalendarYearDesc` | Calendar year. |
| `CalendarQtrID` / `CalendarQtrDesc` | Calendar quarter. |
| `CalendarMonthID` / `CalendarMonthDesc` | Calendar month. |
| `CalendarWeekID` / `CalendarWeekDesc` | Calendar week. |
| `DayOfWeekNum` / `DayOfWeekDesc` | Day of week. |
| `FiscalYearID` / `FiscalYearDesc` | Fiscal year. |
| `FiscalQtrID` / `FiscalQtrDesc` | Fiscal quarter. |
| `HolidayFlag` | Holiday indicator. |

### `stg_HoldingHistory` — `HoldingHistory.txt`

| Column | Description |
|---|---|
| `HH_H_T_ID` | Holding history identifier. |
| `HH_T_ID` | Trade identifier (FK to `stg_Trade`). |
| `HH_BEFORE_QTY` | Quantity before the trade. |
| `HH_AFTER_QTY` | Quantity after the trade. |

### `stg_Industry` — `Industry.txt`

| Column | Description |
|---|---|
| `IN_ID` | Industry identifier. |
| `IN_NAME` | Industry name. |
| `IN_SC_ID` | Industry sector identifier. |

### `stg_StatusType` — `StatusType.txt`

| Column | Description |
|---|---|
| `ST_ID` | Status identifier. |
| `ST_NAME` | Status name. |

### `stg_TaxRate` — `TaxRate.txt`

| Column | Description |
|---|---|
| `TX_ID` | Tax rate identifier. |
| `TX_NAME` | Tax rate name. |
| `TX_RATE` | Tax rate value. |

### `stg_Time` — `Time.txt` (time dimension source)

| Column | Description |
|---|---|
| `SK_TimeID` | Surrogate time key. |
| `TimeValue` | Time value. |
| `HourID` / `HourDesc` | Hour. |
| `MinuteID` / `MinuteDesc` | Minute. |
| `SecondID` / `SecondDesc` | Second. |
| `MarketHoursFlag` | Market-hours indicator. |
| `OfficeHoursFlag` | Office-hours indicator. |

### `stg_TradeHistory` — `TradeHistory.txt`

| Column | Description |
|---|---|
| `TH_T_ID` | Trade identifier (FK to `stg_Trade`). |
| `TH_DTS` | Timestamp of the status change. |
| `TH_ST_ID` | Status identifier (FK to `stg_StatusType`). |

### `stg_Trade` — `Trade.txt`

| Column | Description |
|---|---|
| `T_ID` | Trade identifier. |
| `T_DTS` | Trade timestamp. |
| `T_ST_ID` | Trade status (FK to `stg_StatusType`). |
| `T_TT_ID` | Trade type (FK to `stg_TradeType`). |
| `T_IS_CASH` | Cash/margin indicator. |
| `T_S_SYMB` | Security symbol. |
| `T_QTY` | Traded quantity. |
| `T_BID_PRICE` | Bid price. |
| `T_CA_ID` | Account identifier (FK to `stg_Account`). |
| `T_EXEC_NAME` | Execution name. |
| `T_TRADE_PRICE` | Trade price. |
| `T_CHRG` | Charge. |
| `T_COMM` | Commission. |
| `T_TAX` | Tax. |

### `stg_TradeType` — `TradeType.txt`

| Column | Description |
|---|---|
| `TT_ID` | Trade type identifier. |
| `TT_NAME` | Trade type name. |
| `TT_IS_SELL` | Sell indicator. |
| `TT_IS_MRKT` | Market-order indicator. |

### `stg_WatchHistory` — `WatchHistory.txt`

| Column | Description |
|---|---|
| `W_C_ID` | Customer identifier. |
| `W_S_SYMB` | Security symbol. |
| `W_DTS` | Timestamp when added to the watchlist. |
| `W_ACTION` | Action (`ADD`/`REMOVE`). |

### `stg_HR` — `HR.csv` (human resources)

`EmployeeID, ManagerID, EmployeeFirstName, EmployeeLastName, EmployeeMI, EmployeeJobCode, EmployeeBranch, EmployeeOffice, EmployeePhone`

### `stg_Prospect` — `Prospect.csv`

`AgencyID, LastName, FirstName, MiddleInitial, Gender, AddressLine1, AddressLine2, PostalCode, City, State, Country, Phone, Income, NumberCars, NumberChildren, MaritalStatus, Age, CreditRating, OwnOrRentFlag, Employer, NumberCreditCards, NetWorth`

## 5. Usage examples

The views live only in the Spark session that ran the loader. Query them with SQL:

```sql
SELECT T_ID, T_DTS, T_S_SYMB, T_QTY, T_TRADE_PRICE
FROM stg_Trade
WHERE T_ST_ID = 'SB';
```

```sql
SELECT th.TH_T_ID, th.TH_DTS, st.ST_NAME
FROM stg_TradeHistory th
JOIN stg_StatusType st ON th.TH_ST_ID = st.ST_ID;
```

```sql
SELECT p.AgencyID, p.LastName, p.FirstName, p.CreditRating, p.NetWorth
FROM stg_Prospect p
WHERE p.CreditRating = 'AAA';
```

## 6. Important notes for downstream developers

1. The views are **temporary Spark SQL views**, scoped to the session that registered them. They are not persistent tables.
2. **All columns are `STRING`** — dates, amounts and flags must be cast in the transformation layer.
3. The column names come from `src/load_source/source_schemas.py` (`HISTORICAL_FILES`), not from file headers — the files have no header row.
4. Files configured but missing on disk are **skipped with a warning** (currently `Account.txt`); check the loader logs before assuming a view exists.
5. Source data only: no surrogate keys, no SCD logic, no type conversion are applied at this stage.
