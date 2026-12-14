# AUTO CDC with SCD Type 1

## Overview

This implementation demonstrates Change Data Capture (CDC) processing using Databricks Lakeflow AUTO CDC.

The exercise covers:

- Synthetic customer CDC event generation.
- Bronze ingestion using COPY INTO.
- Incremental change processing with AUTO CDC.
- INSERT, UPDATE, and DELETE operations.
- SCD Type 1 implementation.
- Event sequencing and data validation.

## Architecture

The implementation uses two independent Databricks pipelines:

1. Bronze ingestion: stores the original CDC events.
2. Silver processing: applies CDC changes and maintains the latest customer state.

**Data flow:**

`CSV Events → Bronze → Lakeflow AUTO CDC → Silver`

### Source

The synthetic dataset contains six customer events:

| Sequence | Customer | Operation | Segment |
|---:|---|---|---|
| 1 | CUST001 | INSERT | REGULAR |
| 2 | CUST002 | INSERT | PREMIUM |
| 3 | CUST001 | UPDATE | VIP |
| 4 | CUST002 | DELETE | PREMIUM |
| 5 | CUST003 | INSERT | REGULAR |
| 6 | CUST003 | UPDATE | PREMIUM |

The generator is implemented in:

`src/generators/cdc_events.py`

The dataset is stored in:

`data/samples/cdc_events/customers_cdc_events.csv`

## Bronze Ingestion

The source CSV is uploaded to the Unity Catalog volume:

`/Volumes/retail/bronze/raw/incoming/cdc_events/`

The Bronze Delta table is:

`retail.bronze.customers_cdc_events`

Data ingestion is performed using COPY INTO.

| Metric | Result |
|---|---:|
| Affected rows | 6 |
| Inserted rows | 6 |
| Skipped corrupt files | 0 |

Bronze preserves the original CDC events, including UPDATE and DELETE operations.

## AUTO CDC Configuration

The Silver pipeline uses:

- Pipeline name: `retail-customers-auto-cdc-scd1`
- Product edition: Advanced
- Compute: Serverless
- Source table: `retail.bronze.customers_cdc_events`
- Target table: `retail.silver.customers_scd1`

The implementation uses `create_auto_cdc_flow()` with the following configuration:

| Parameter | Configuration |
|---|---|
| Target | `customers_scd1` |
| Source | `customers_cdc_source` |
| Primary key | `customer_id` |
| Sequence column | `sequence_num` |
| Delete condition | `operation = 'DELETE'` |
| Excluded columns | `operation`, `sequence_num` |
| SCD type | 1 |

SCD Type 1 overwrites previous customer values instead of preserving historical versions.

## Silver Results

The final Silver table contains the latest state of each active customer.

`retail.silver.customers_scd1`

| Customer ID | Customer Name | Segment | City |
|---|---|---|---|
| CUST001 | Carlos Ramirez | VIP | Lima |
| CUST003 | Jose Fernandez | PREMIUM | Cusco |

CUST002 was removed after its DELETE event was processed.

## Data Validation

The final validation confirmed the consistency between Bronze and Silver.

| Metric | Expected | Actual |
|---|---:|---:|
| Bronze events | 6 | 6 |
| Unique customers in Bronze | 3 | 3 |
| Current Silver customers | 2 | 2 |
| Deleted customer remaining | 0 | 0 |

All functional validations passed.

## Key Learnings

- Understand CDC as a mechanism for processing changes in source systems.
- Distinguish INSERT, UPDATE, and DELETE events.
- Use sequence columns to process changes in the correct order.
- Implement Lakeflow AUTO CDC with `create_auto_cdc_flow()`.
- Apply SCD Type 1 to maintain the latest state of dimensional entities.
- Separate raw event ingestion from downstream change processing.
- Validate the final state against the original event stream.
