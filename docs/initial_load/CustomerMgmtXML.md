# CustomerMgmt XML – Source Temporary View

## 1. Overview

The `CustomerMgmt.xml` source file is parsed and registered as a Spark temporary view named **`stg_customermgmt`**.

This view preserves the original hierarchical structure of the XML document. It is not flattened during ingestion, and no business transformations are applied at this stage.

According to the TPC-DI specification, this source is used during the Historical Load (Batch 1) to populate two Data Warehouse dimensions:

- `DimCustomer`
- `DimAccount`

Each row in the temporary view represents one XML `Action`.

## 2. Temporary View Schema

The view contains three top-level columns:

| Column | Data type | Description |
|---|---|---|
| `ActionType` | STRING | Type of customer/account action. |
| `ActionTS` | STRING | Timestamp when the action occurred (`YYYY-MM-DDTHH:MM:SS`). |
| `Customer` | STRUCT | Nested customer information, including customer attributes and accounts. |

### Customer STRUCT

The `Customer` column contains the following fields:

| Field | Data type | Description |
|---|---|---|
| `C_ID` | STRING | Customer identifier. |
| `C_TAX_ID` | STRING | Customer tax identifier. |
| `C_GNDR` | STRING | Customer gender. |
| `C_TIER` | STRING | Customer tier. |
| `C_DOB` | STRING | Customer date of birth. |
| `Name` | STRUCT | Customer name information. |
| `Address` | STRUCT | Customer address information. |
| `ContactInfo` | STRUCT | Email addresses and phone numbers. |
| `TaxInfo` | STRUCT | Local and national tax identifiers. |
| `Account` | ARRAY<STRUCT> | List of accounts associated with the customer in this action. |

### Nested structures

**Name**

| Field | Description |
|---|---|
| `C_L_NAME` | Last name. |
| `C_F_NAME` | First name. |
| `C_M_NAME` | Middle initial. |

**Address**

| Field | Description |
|---|---|
| `C_ADLINE1` | Address line 1. |
| `C_ADLINE2` | Address line 2. |
| `C_ZIPCODE` | ZIP/postal code. |
| `C_CITY` | City. |
| `C_STATE_PROV` | State or province. |
| `C_CTRY` | Country. |

**ContactInfo**

| Field | Description |
|---|---|
| `C_PRIM_EMAIL` | Primary email address. |
| `C_ALT_EMAIL` | Alternate email address. |
| `C_PHONE_1` | Primary phone number (STRUCT). |
| `C_PHONE_2` | Secondary phone number (STRUCT). |
| `C_PHONE_3` | Third phone number (STRUCT). |

Each phone number STRUCT contains:

- `C_CTRY_CODE`
- `C_AREA_CODE`
- `C_LOCAL`
- `C_EXT`

**TaxInfo**

| Field | Description |
|---|---|
| `C_LCL_TX_ID` | Local tax rate identifier. |
| `C_NAT_TX_ID` | National tax rate identifier. |

**Account (ARRAY of STRUCTs)**

Each account element contains:

| Field | Description |
|---|---|
| `CA_ID` | Account identifier (attribute in the XML). |
| `CA_TAX_ST` | Account tax status (attribute in the XML). |
| `CA_B_ID` | Managing broker identifier. |
| `CA_NAME` | Account name/description. |

## 3. Important Data Characteristics

- **One row represents one Action**, not one customer or one account.
- A customer can appear in multiple rows because the XML records successive actions over time.
- The `Account` field is an array. It may contain one or more accounts, or be empty when the action does not provide account information.
- Nested structures such as `Name`, `Address`, `ContactInfo`, and `TaxInfo` may be `NULL` when they are not included in the corresponding action.
- Missing XML elements and empty XML elements are represented as `NULL`.
- All fields are initially loaded as strings. Data type conversions should be handled in the transformation layer.
- No SCD Type 2 logic, joins, surrogate key lookups, or business rules are applied during ingestion.

## 4. Action Types

The `ActionType` column identifies the operation represented by each row.

| ActionType | Description | Target dimension(s) affected |
|---|---|---|
| `NEW` | New customer with one or more new accounts. | `DimCustomer`, `DimAccount` |
| `ADDACCT` | One or more new accounts for an existing customer. | `DimAccount` |
| `UPDACCT` | Updates to existing account information. | `DimAccount` |
| `UPDCUST` | Updates to existing customer information. | `DimCustomer`, with corresponding account history-tracking updates |
| `CLOSEACCT` | Closes one or more existing accounts. | `DimAccount` |
| `INACT` | Marks an existing customer and their active accounts as inactive. | `DimCustomer`, `DimAccount` |

**Important:** Not every action contains account information. For example, `UPDCUST` and `INACT` can require updates to existing `DimAccount` records even when the `Account` array is empty.

## 5. Querying the Temporary View

The nested fields can be accessed directly using Spark SQL dot notation.

Example – retrieving customer information:

```sql
SELECT
    ActionType,
    ActionTS,
    Customer.C_ID,
    Customer.Name.C_F_NAME,
    Customer.Name.C_L_NAME,
    Customer.Address.C_CITY,
    Customer.ContactInfo.C_PRIM_EMAIL
FROM stg_customermgmt;
```

Example – retrieving individual account records:

```sql
SELECT
    cm.ActionType,
    cm.ActionTS,
    cm.Customer.C_ID,
    acc.CA_ID,
    acc.CA_B_ID,
    acc.CA_NAME,
    acc.CA_TAX_ST
FROM stg_customermgmt cm
LATERAL VIEW EXPLODE(cm.Customer.Account) exploded_accounts AS acc;
```

The second query produces one row per account contained in the original action. Actions with an empty account array do not produce rows in this exploded result.

## 6. Responsibilities of the Transformation Layer

The `stg_customermgmt` view is the raw, structured source input for the following transformations:

- **DimCustomer:** Extract customer attributes, interpret customer-related actions, perform lookups against reference data (e.g. `stg_TaxRate`), and implement the required history-tracking logic.
- **DimAccount:** Extract account information, interpret account-related actions, resolve broker and customer surrogate keys, and implement the required history-tracking logic.

The transformation modules should use the original `stg_customermgmt` view as their input. The ingestion layer should not modify its structure or apply business rules.