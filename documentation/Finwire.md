# FINWIRE Source Data and Temporary Views

## 1. Purpose and scope

This document describes the FINWIRE source data ingested during the TPC-DI Historical Load and the three Spark temporary views made available to downstream ETL transformations.

It is intended for developers responsible for implementing warehouse tables that depend on FINWIRE data, particularly `DimCompany`, `DimSecurity` and `Financial`.

The FINWIRE ingestion process does not implement the business transformations required to populate these warehouse tables. Its responsibility is to read, parse and expose the source records in a structured format through Spark temporary views.

## 2. Source files

FINWIRE is a fixed-width source format. Unlike CSV files, fields are not separated by delimiters. Each field occupies a predefined number of character positions.

The source files are located in the Historical Load input directory:

`data/generated/sf3/Batch1/`

The files follow this naming convention:

- `FINWIREYYYYQ1`
- `FINWIREYYYYQ2`
- `FINWIREYYYYQ3`
- `FINWIREYYYYQ4`

Each file corresponds to a financial quarter.

The same directory also contains audit files, for example:

`FINWIRE2007Q3_audit.csv`

These files are explicitly excluded from the FINWIRE data ingestion. The loader selects regular files whose names start with `FINWIRE` and do not end with `.csv`.

The selected files are sorted by filename before being passed to Spark.

## 3. FINWIRE record types

FINWIRE contains three record types, identified by the `RecType` field:

| Record type | Description | Resulting temporary view |
|---|---|---|
| CMP | Company information | `stg_finwire_cmp` |
| SEC | Security information | `stg_finwire_sec` |
| FIN | Financial information | `stg_finwire_fin` |

The record type is located at character positions 16–18 of each source line. In Python's zero-based indexing, this corresponds to `line[15:18]`.

The three record types are parsed independently using their corresponding field definitions from the TOML configuration.

## 4. Temporary view: `stg_finwire_cmp`

### Purpose

Contains the company records extracted from FINWIRE files.

This view is the source for the historical company information required to populate `DimCompany`.

### Schema

| Column | Type | Description |
|---|---|---|
| `PTS` | STRING | Point-in-time timestamp associated with the source record. Format: `YYYYMMDD-HHMMSS`. |
| `RecType` | STRING | Record type. Always `CMP`. |
| `CompanyName` | STRING | Company name. |
| `CIK` | STRING | Company Identification Number. Leading zeros must be preserved. |
| `Status` | STRING | Company status, such as `ACTV` or `INAC`. |
| `IndustryID` | STRING | Industry identifier. |
| `SPrating` | STRING | Standard & Poor's rating. |
| `FoundingDate` | STRING | Company founding date. Format: `YYYYMMDD`. |
| `AddrLine1` | STRING | First address line. |
| `AddrLine2` | STRING | Second address line. |
| `PostalCode` | STRING | Postal code. |
| `City` | STRING | City. |
| `StateProvince` | STRING | State or province. |
| `Country` | STRING | Country. |
| `CEOname` | STRING | Chief Executive Officer's name. |
| `Description` | STRING | Company description. |

### Important considerations

- `CIK` is represented as a string to preserve leading zeros.
- `PTS` identifies the timestamp associated with the record and is relevant when implementing historical company versions.
- The source records provide company information, but the SCD Type 2 logic must be implemented in the downstream transformation.
- The temporary view does not calculate surrogate keys, effective dates or end dates for the warehouse dimension.

### Example query

```sql
SELECT
    PTS,
    CompanyName,
    CIK,
    Status,
    IndustryID,
    FoundingDate,
    Country
FROM stg_finwire_cmp
LIMIT 10;
```

## 5. Temporary view: `stg_finwire_sec`

### Purpose

Contains security records extracted from FINWIRE files.

This view is the source for the historical security information required to populate `DimSecurity`.

### Schema

| Column | Type | Description |
|---|---|---|
| `PTS` | STRING | Point-in-time timestamp. Format: `YYYYMMDD-HHMMSS`. |
| `RecType` | STRING | Record type. Always `SEC`. |
| `Symbol` | STRING | Security symbol. |
| `IssueType` | STRING | Security issue type. |
| `Status` | STRING | Security status. |
| `Name` | STRING | Security name. |
| `ExID` | STRING | Exchange identifier. |
| `ShOut` | STRING | Shares outstanding. |
| `FirstTradeDate` | STRING | First trading date. Format: `YYYYMMDD`. |
| `FirstTradeExchg` | STRING | First trading exchange. |
| `Dividend` | STRING | Dividend information. |
| `CoNameOrCIK` | STRING | Company identifier: either a CIK or a company name. |

### Important considerations

`CoNameOrCIK` is a variable-width source field. It can contain:

- A 10-character CIK.
- A 60-character company name.

The field must be interpreted as a string. CIK values must retain their leading zeros.

When implementing `DimSecurity`, the company reference must be resolved against `DimCompany`. The lookup must account for the company version that was valid at the security record's timestamp (`PTS`).

The temporary view does not perform this lookup or generate `SK_CompanyID`.

The `Symbol` field is the natural identifier used to identify a security across its historical versions. The appropriate SCD Type 2 logic belongs to the downstream dimension transformation.

### Example query

```sql
SELECT
    PTS,
    Symbol,
    IssueType,
    Status,
    Name,
    ExID,
    CoNameOrCIK
FROM stg_finwire_sec
LIMIT 10;
```

## 6. Temporary view: `stg_finwire_fin`

### Purpose

Contains financial records extracted from FINWIRE files.

This view provides the source data required to populate the `Financial` warehouse table.

### Schema

| Column | Type | Description |
|---|---|---|
| `PTS` | STRING | Point-in-time timestamp. Format: `YYYYMMDD-HHMMSS`. |
| `RecType` | STRING | Record type. Always `FIN`. |
| `Year` | STRING | Financial year. |
| `Quarter` | STRING | Financial quarter (1–4). |
| `QtrStartDate` | STRING | Quarter start date. Format: `YYYYMMDD`. |
| `PostingDate` | STRING | Financial posting date. Format: `YYYYMMDD`. |
| `Revenue` | STRING | Company revenue. |
| `Earnings` | STRING | Company earnings. |
| `EPS` | STRING | Basic earnings per share. |
| `DilutedEPS` | STRING | Diluted earnings per share. |
| `Margin` | STRING | Financial margin. |
| `Inventory` | STRING | Inventory value. |
| `Assets` | STRING | Total assets. |
| `Liabilities` | STRING | Total liabilities. |
| `ShOut` | STRING | Basic shares outstanding. |
| `DilutedShOut` | STRING | Diluted shares outstanding. |
| `CoNameOrCIK` | STRING | Company identifier: either a CIK or a company name. |

### Important considerations

- Financial values are initially exposed as strings. They must be cast to the appropriate numeric types during the downstream transformation.
- Dates are initially represented as strings in `YYYYMMDD` format.
- `Year` and `Quarter` are also strings at the ingestion stage.
- `CoNameOrCIK` must be resolved against `DimCompany` to obtain the corresponding company surrogate key.
- The company lookup must consider the historical validity period associated with the FINWIRE record's `PTS`.
- The source specification requires no more than one FIN record per company per quarter.

The `Financial` view contains the source attributes, not the final warehouse keys or converted target data types.

### Example query

```sql
SELECT
    Year,
    Quarter,
    QtrStartDate,
    PostingDate,
    Revenue,
    Earnings,
    EPS,
    Assets,
    Liabilities,
    CoNameOrCIK
FROM stg_finwire_fin
LIMIT 10;
```

## 7. Relationship between the views and warehouse tables

The following diagram illustrates the intended downstream use of the temporary views:

```text
                  FINWIRE source files
                           |
                    Fixed-width parsing
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
        stg_finwire_cmp   stg_finwire_sec   stg_finwire_fin
             |             |             |
             v             |             |
         DimCompany        |             |
             |             |             |
             +-------------+             |
             |                           |
             v                           v
         DimSecurity                  Financial
```

`DimCompany` is an important dependency because both security and financial records contain a company reference that must be resolved.

The downstream transformations are responsible for:

- Creating surrogate keys.
- Resolving company references.
- Implementing historical versioning where required.
- Converting source strings into the appropriate target data types.
- Applying the business rules defined by the TPC-DI specification.
- Loading the final warehouse tables.

## 8. Data validation performed

The ingestion output was validated using the SF3 dataset.

| Validation | Result |
|---|---:|
| CMP records | 1,500 |
| SEC records | 2,400 |
| FIN records | 98,576 |
| Invalid record types | 0 |
| NULL values in selected key fields | 0 |
| Invalid PTS formats | 0 |
| Duplicate groups under the tested keys | 0 |

Additional checks confirmed:

- `PTS` has a length of 15 characters.
- `CIK` has a length of 10 characters.
- `Symbol` has a maximum length of 15 characters.
- `CoNameOrCIK` has observed lengths between 10 and 60 characters.

These results validate the ingestion and parsing checks performed on the SF3 dataset. They do not replace the referential-integrity checks that must be performed when the company lookups are implemented.

## 9. Important implementation notes for downstream developers

1. The views are temporary Spark SQL views. They are available within the Spark session in which they are registered and are not persistent warehouse tables.
2. All columns are exposed as `STRING`, including dates and numeric values.
3. Do not remove leading zeros from CIK values.
4. Do not assume that records are available in chronological processing order. Use explicit ordering by `PTS` where required.
5. The views contain source data only. Business transformations, surrogate-key generation and SCD logic must be implemented separately.
6. FINWIRE ingestion is part of the Historical Load process.