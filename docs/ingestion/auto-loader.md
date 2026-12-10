
# Auto Loader - Incremental Ingestion

## Objective

Implement incremental data ingestion using Databricks Auto Loader
(`cloudFiles`) to detect and process new customer CSV files.

## Architecture

```text
Incremental CSV files
        |
        v
Unity Catalog Volume
/incoming/customers/
        |
        v
Databricks Auto Loader
(cloudFiles)
        |
        v
Delta Lake Bronze
retail.bronze.customers
```

## Configuration

| Component | Location |
|---|---|
| Source | `/Volumes/retail/bronze/raw/incoming/customers/` |
| Schema location | `/Volumes/retail/bronze/raw/_schemas/customers/` |
| Checkpoint | `/Volumes/retail/bronze/raw/_checkpoints/customers/` |
| Target table | `retail.bronze.customers` |
| Source format | CSV |
| Output format | Delta |
| Trigger | Available Now |
| Output mode | Append |

## Schema

The ingestion process uses an explicit PySpark schema
with 14 columns to ensure data type consistency.

## Execution Results

| Metric | Result |
|---|---:|
| Historical customers | 10,000 |
| Incremental customers | 100 |
| Final customer records | 10,100 |
| Unique customer IDs | 10,100 |

## Idempotency Validation

The ingestion process was executed twice using the same
checkpoint location.

The second execution did not reprocess the previously
ingested file.

Final record count remained at 10,100.

## Technologies

- Databricks Auto Loader
- Apache Spark Structured Streaming
- Delta Lake
- Unity Catalog Volumes
- PySpark
