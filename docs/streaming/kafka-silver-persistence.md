# Kafka Silver Persistence

## Overview

This component implements the persistence of processed Kafka sales events into the Silver and Quarantine layers of the Retail Lakehouse Platform.

It uses Delta Lake and MERGE operations to support incremental processing while preventing duplicate records during repeated executions.

## Architecture

**Data flow:**

Bronze (`retail.bronze.sales_kafka_raw`) → Silver Processing → Data Quality Validation → Delta MERGE → Silver / Quarantine

### Technologies

- Python
- PySpark
- Delta Lake
- Databricks
- Unity Catalog
- Apache Spark

## Target Tables

Two Delta tables were introduced in the Silver layer.

| Table | Purpose |
|---|---|
| `retail.silver.sales_kafka_silver` | Stores validated Kafka sales events |
| `retail.silver.sales_kafka_quarantine` | Stores rejected events for further investigation |

Both tables preserve the event information and Kafka metadata required for traceability.

## Implementation

Persistence logic was added to:

`src/pipelines/silver/kafka_sales_silver.py`

The validation notebook was updated:

`notebooks/streaming/02_kafka_silver_test.py`

### 1. Persist Valid Events

Function:

`persist_valid_events(spark, valid_df)`

Responsibilities:

- Create the Silver Delta table when it does not exist.
- Use Delta MERGE when the table already exists.
- Match records using `event_id`.
- Update existing records when a matching event is found.
- Insert new events when no match exists.

**MERGE condition:**

`target.event_id = source.event_id`

### 2. Persist Quarantined Events

Function:

`persist_quarantine_events(spark, quarantine_df)`

Responsibilities:

- Create the Quarantine Delta table when it does not exist.
- Use Delta MERGE for subsequent executions.
- Match records using `event_id`.
- Update existing records or insert new rejected events.

This provides the persistence mechanism for records that fail data quality validations.

## Idempotency

The Silver persistence process was executed multiple times using the same source data.

The second execution did not create duplicate records.

| Metric | First execution | Second execution |
|---|---:|---:|
| Total Silver records | 13 | 13 |
| Distinct event IDs | 13 | 13 |

The results confirm that repeated processing of the same valid events does not increase the number of records in the Silver table.

## Validation Results

The following SQL query was used to validate the persistence results:

```sql
SELECT
    'sales_kafka_silver' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT event_id) AS unique_events
FROM retail.silver.sales_kafka_silver

UNION ALL

SELECT
    'sales_kafka_quarantine' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT event_id) AS unique_events
FROM retail.silver.sales_kafka_quarantine;
```

### Results

| Table | Total records | Unique events |
|---|---:|---:|
| `sales_kafka_silver` | 13 | 13 |
| `sales_kafka_quarantine` | 0 | 0 |

All 13 events were successfully persisted in Silver.

The Quarantine table was created and validated as an empty table because no events failed the implemented quality rules during testing.

## Data Integrity

The persisted Silver records were inspected to verify:

- Event identifiers and business attributes.
- Event timestamps.
- Store, customer, and product identifiers.
- Quantity, unit price, and total amount.
- Transaction currency.
- Kafka topic, partition, offset, and timestamp metadata.

The inspected records retained the expected business values and ingestion metadata.

## Outcome

The Kafka Silver persistence component completes the initial Bronze-to-Silver streaming data processing flow.

It introduces Delta Lake persistence, incremental MERGE operations, and validated idempotency for valid events.

The resulting architecture provides a foundation for downstream analytics and future streaming enhancements.