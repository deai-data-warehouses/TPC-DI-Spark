# FINWIRE Ingestion: Spark Implementation and Technical Design

## 1. Overview

The FINWIRE ingestion component was implemented using PySpark to read and process the FINWIRE fixed-width source files as part of the TPC-DI Historical Load.

The main objective was to use Spark's distributed processing capabilities instead of loading all source records into Python collections on the driver.

The implementation combines:

- Python for source-file discovery and custom fixed-width parsing logic.
- Spark RDDs for distributed file reading, parsing and record classification.
- Spark broadcast variables for distributing parsing configuration.
- RDD persistence to reuse intermediate results.
- Spark DataFrames and temporary SQL views to expose structured source data to subsequent ETL transformations.

The ingestion component is implemented in `finwire_loader.py`.

## 2. Processing architecture

The ingestion pipeline follows these steps:

1. Validate the source directory.
2. Identify the FINWIRE data files and exclude audit CSV files.
3. Read the selected files using Spark.
4. Distribute the parsing configuration to the executors.
5. Parse and classify the source records using RDD transformations.
6. Separate the three record types.
7. Create DataFrames with explicit schemas.
8. Register the resulting DataFrames as temporary SQL views.

Conceptually:

```text
FINWIRE source files
        |
        v
Python file discovery
        |
        v
SparkContext.textFile()
        |
        v
Raw records RDD
        |
        v
Broadcast parsing configuration
        |
        v
map(parse_and_classify)
        |
        v
filter(blank records)
        |
        v
persist(MEMORY_AND_DISK)
        |
        +------------------+
        |                  |
        v                  v
  filter(CMP)         filter(SEC)         filter(FIN)
        |                  |                  |
        v                  v                  v
   DataFrame            DataFrame           DataFrame
        |                  |                  |
        v                  v                  v
 stg_finwire_cmp          stg_finwire_sec         stg_finwire_fin
```

## 3. Source-file discovery

### Code location

Inside `load_finwire_files()`:

```python
finwire_files = sorted(
    file_path
    for file_path in source_path.iterdir()
    if file_path.is_file()
    and file_path.name.startswith(FINWIRE_PREFIX)
    and not file_path.name.endswith(".csv")
)
```

### Implementation details

Python is used to identify the input files before Spark reads their contents.

This is a deliberate separation of responsibilities:

- Python handles filesystem discovery and selection.
- Spark handles the reading and distributed processing of the selected file contents.

The selection criteria ensure that only regular files beginning with `FINWIRE` are included, while audit CSV files are excluded.

The resulting file paths are sorted before being passed to Spark.

Sorting the file paths does not guarantee that Spark processes the records in chronological order. Any downstream transformation requiring temporal ordering must explicitly order records by `PTS`.

## 4. Distributed file reading

### Code location

Inside `load_finwire_files()`:

```python
raw_records = spark.sparkContext.textFile(
    ",".join(str(file_path) for file_path in finwire_files)
)
```

### Spark functionality: `SparkContext.textFile()`

`textFile()` is a Spark API that reads text files and returns an RDD of strings.

Each element of the resulting RDD represents one line from the input files.

Instead of explicitly reading every line into a Python list on the driver, Spark manages the reading through its distributed data-processing infrastructure.

The returned RDD is divided into partitions. Spark can schedule tasks to process these partitions independently.

This changes the ingestion architecture from a driver-centric Python reading loop to a Spark-managed data-reading process.

The file-discovery step remains local Python code, but the source records are processed through Spark.

## 5. Distributed configuration using broadcast variables

### Code location

Inside `load_finwire_files()`:

```python
schemas_broadcast = spark.sparkContext.broadcast(
    settings.finwire_schemas
)
```

### Spark functionality: Broadcast Variables

The FINWIRE parser requires the field definitions stored in the TOML configuration.

These definitions describe the fields associated with each record type, including their names and fixed widths.

A Spark broadcast variable distributes a read-only value to the executors so that it can be accessed by tasks without repeatedly including the configuration in each record-processing operation.

The parsing configuration is accessed through:

```python
schemas_broadcast.value
```

This allows the parsing function to retrieve the appropriate schema for each record type.

The broadcast variable is particularly appropriate here because the configuration is relatively small and shared across all records.

## 6. Distributed parsing and record classification

### Code location

The parsing functions are defined outside `load_finwire_files()`:

- `parse_finwire_record()`
- `parse_and_classify()`

The distributed execution is initiated here:

```python
parsed_records = (
    raw_records
    .map(
        lambda line: parse_and_classify(
            line,
            schemas_broadcast.value
        )
    )
    .filter(lambda item: item is not None)
    .persist(StorageLevel.MEMORY_AND_DISK)
)
```

### 6.1. `parse_and_classify()`

This function performs two operations:

1. Identifies the record type using character positions 16–18 (`line[15:18]`).
2. Calls `parse_finwire_record()` with the corresponding schema.

Empty lines are ignored, while records shorter than the minimum record-type position or containing an unknown record type raise an exception.

The function returns a tuple containing the record type and the parsed record:

```python
(record_type, record)
```

### 6.2. `parse_finwire_record()`

This function implements the fixed-width parsing logic.

It iterates over the fields defined in the TOML configuration and maintains an offset indicating the current character position.

For fields with a configured width:

```python
value = line[offset:offset + width]
offset += width
```

For the variable-width final field:

```python
if field.width is None:
    value = line[offset:]
```

This is used for `CoNameOrCIK`, which occupies the remaining part of the record and can represent either a 10-character CIK or a 60-character company name in the source format.

Each extracted value is stripped of surrounding whitespace before being added to the resulting dictionary.

The parsing logic is custom Python code executed as part of the RDD transformation.

### 6.3. RDD `map()`

The `map()` transformation applies `parse_and_classify()` to every input line.

This means that the custom parsing logic is executed as part of Spark's distributed processing tasks, rather than through a sequential Python loop on the driver.

### 6.4. RDD `filter()`

The first `filter()` removes empty-line results:

```python
.filter(lambda item: item is not None)
```

This ensures that subsequent operations receive only parsed records.

## 7. RDD persistence and lazy evaluation

### Code location

Inside the RDD processing pipeline:

```python
.persist(StorageLevel.MEMORY_AND_DISK)
```

### Spark functionality: Persistence

The parsed records are reused to create three separate datasets: CMP, SEC and FIN.

Without persistence, Spark may need to recompute the preceding transformations when the different record-type datasets are evaluated.

`MEMORY_AND_DISK` instructs Spark to retain the computed RDD partitions in memory where possible and use disk storage when necessary.

This is useful because the same parsed intermediate dataset is reused by multiple downstream transformations.

### Lazy evaluation

RDD transformations such as `map()` and `filter()` are lazy.

They define the processing operations, but do not necessarily execute immediately when the corresponding Python statements are evaluated.

The RDD is materialized when an action requires its data.

Persistence also follows this lazy execution model: it does not immediately force all partitions to be loaded into memory.

In the current implementation, the parsed RDD is returned by `load_finwire_files()` so that the caller can explicitly release the persisted data after the downstream processing no longer needs it.

For example:

```python
parsed_records = load_finwire_files(spark, settings)

# Execute downstream transformations.

if parsed_records is not None:
    parsed_records.unpersist()
```

## 8. Separating record types

### Code location

Inside `load_finwire_files()`:

```python
record_types = ["CMP", "SEC", "FIN"]

for record_type in record_types:

    records = (
        parsed_records
        .filter(lambda item: item[0] == record_type)
        .map(lambda item: item[1])
    )
```

### Spark functionality: RDD transformations

The parsed RDD contains tuples with the record type and the corresponding parsed dictionary.

The implementation creates three derived RDDs by applying:

- `filter()` to retain records belonging to the requested type.
- `map()` to extract the parsed dictionary from each tuple.

The result is three independent RDDs containing the fields associated with their respective record types.

Because they derive from the persisted parsed RDD, Spark can reuse the intermediate parsing results.

## 9. Creating structured DataFrames

### Code location

The schema construction is implemented in `_schema_for()`:

```python
def _schema_for(fields: list) -> StructType:
    return StructType([
        StructField(field.name, StringType(), True)
        for field in fields
    ])
```

DataFrames are created inside `load_finwire_files()`:

```python
schema = _schema_for(
    settings.finwire_schemas[record_type].fields
)

df = spark.createDataFrame(records, schema=schema)
```

### Spark functionality: DataFrames and explicit schemas

Once the records have been parsed and classified, they are converted into Spark DataFrames.

An explicit `StructType` schema is generated from the TOML field definitions.

Each field is declared as:

- A `StructField` with the corresponding source column name.
- A `StringType` data type.
- Nullable.

All source attributes are initially represented as strings.

This is intentional because the ingestion stage is responsible for preserving the source values and exposing a consistent structure. Type conversion and business transformations are performed in subsequent ETL stages.

Using explicit schemas also avoids relying on automatic schema inference.

## 10. Registering temporary SQL views

### Code location

Inside `load_finwire_files()`:

```python
view_name = f"stg_finwire_{record_type.lower()}"

df.createOrReplaceTempView(view_name)
```

### Spark functionality: Temporary SQL Views

Each DataFrame is registered as a temporary SQL view.

The resulting views are:

| Record type | Temporary view |
|---|---|
| CMP | `stg_finwire_cmp` |
| SEC | `stg_finwire_sec` |
| FIN | `stg_finwire_fin` |

These views allow downstream ETL transformations to access the source data using Spark SQL.

For example:

```sql
SELECT
    PTS,
    CompanyName,
    CIK
FROM stg_finwire_cmp;
```

The views are temporary and associated with the Spark session. They are not persistent warehouse tables.

This provides a separation between source ingestion and business transformation logic: the ingestion component exposes structured source records, while the downstream components implement the required dimensional and fact-table transformations.

## 11. Validation and execution results

The implementation was tested using the SF3 dataset.

The resulting record counts were:

| Temporary view | Number of records |
|---|---:|
| `stg_finwire_cmp` | 1,500 |
| `stg_finwire_sec` | 2,400 |
| `stg_finwire_fin` | 98,576 |
| **Total** | **102,476** |

The validation checks also reported:

- No invalid record types.
- No NULL values in the selected key fields.
- Correct `PTS` lengths.
- Correct CIK and Symbol lengths.
- `CoNameOrCIK` lengths between 10 and 60 characters.
- No invalid `PTS` formats.
- No duplicate groups under the tested natural-key combinations.

These checks provide evidence that the distributed ingestion implementation correctly parses the SF3 FINWIRE records and exposes the expected structured datasets.

## 12. Design decisions and limitations

### Why RDDs were used

FINWIRE is a fixed-width text format requiring custom record parsing.

RDDs provide a flexible interface for applying custom Python functions to individual records while retaining Spark's partition-based processing model.

This makes them appropriate for the initial parsing stage.

### Why DataFrames and SQL views were used afterwards

Once the source records have been parsed into structured fields, DataFrames provide a tabular representation that is better suited to structured transformations.

Registering temporary views allows the downstream ETL components to use Spark SQL for business logic.

### Python execution overhead

The custom parsing functions are Python functions executed as part of RDD transformations. This introduces Python execution and serialization overhead compared with native Spark SQL expressions.

The implementation therefore uses Python for the format-specific parsing stage and DataFrames/Spark SQL for subsequent structured transformations.

### Execution environment

Using Spark RDDs enables partition-based processing, but the actual degree of parallelism depends on the Spark execution environment and its configuration.

In local mode, tasks execute on the local machine. In a distributed cluster, Spark can schedule tasks across multiple executors and machines.

### Persistence lifecycle

The parsed RDD is persisted using `MEMORY_AND_DISK` and returned by the loader. The caller is responsible for calling `unpersist()` once downstream transformations no longer require it.

### Ordering

Sorting the input file paths does not guarantee the order in which Spark processes individual records. Downstream transformations that depend on temporal order must explicitly use `PTS` or another appropriate ordering key.

### Validation scope

The validation performed confirms the structure and basic consistency of the ingested records. It does not validate the business correctness of the final warehouse dimensions or the temporal company lookups. Those checks belong to the downstream ETL transformations.

## 13. Summary

The FINWIRE ingestion component uses Spark at several levels:

1. `SparkContext.textFile()` for reading source files into distributed RDDs.
2. Broadcast variables for distributing parsing configuration.
3. RDD `map()` and `filter()` transformations for parsing and classifying records.
4. `StorageLevel.MEMORY_AND_DISK` for retaining intermediate parsed data.
5. Explicit Spark DataFrame schemas for structuring the source records.
6. `createOrReplaceTempView()` for exposing the resulting datasets through Spark SQL.

The resulting architecture separates file discovery, source-format parsing, structured data representation and business transformations.

This provides a reusable ingestion layer for the subsequent implementation of the TPC-DI warehouse tables.