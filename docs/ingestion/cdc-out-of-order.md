# CDC Out-of-Order Events with AUTO CDC and SCD Type 2

## 1. Objective

Demonstrate how Databricks AUTO CDC processes Change Data Capture (CDC) events that arrive in a different order from their logical business sequence.

The objective is to preserve the correct customer history using `sequence_num`, independently of the physical arrival order of the events.

## 2. Scenario

The experiment simulates three CDC events for customer `CUST004`.

| Arrival order | Operation | Customer segment | Sequence number |
|---:|---|---|---:|
| 1 | UPDATE | VIP | 3 |
| 2 | INSERT | REGULAR | 1 |
| 3 | UPDATE | PREMIUM | 2 |

Events arrive in the order `3 → 1 → 2`, while their logical sequence is `1 → 2 → 3`.

The expected historical progression is:

`REGULAR → PREMIUM → VIP`

## 3. Architecture

The implementation follows this ingestion flow:

```text
Python CDC Generator
        |
        v
CSV File
        |
        v
Unity Catalog Volume
        |
        v
Bronze Delta Table
        |
        v
Databricks AUTO CDC
        |
        v
Silver SCD Type 2 Table
```

### Source and target tables

| Layer | Table |
|---|---|
| Bronze | `retail.bronze.customers_cdc_out_of_order` |
| Silver | `retail.silver.customers_out_of_order_scd2` |

The CSV file is stored in:

`/Volumes/retail/bronze/raw/incoming/cdc_out_of_order/`

## 4. CDC Pipeline Configuration

The pipeline reads the Bronze CDC events as a streaming source and applies them to a Silver streaming table.

The key configuration is:

```python
dp.create_auto_cdc_flow(
    target=TARGET_TABLE,
    source="customers_cdc_out_of_order_source",
    keys=["customer_id"],
    sequence_by=col("sequence_num"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=[
        "operation",
        "sequence_num",
        "arrival_order"
    ],
    stored_as_scd_type=2
)
```

### Important configuration

- `keys`: identifies each customer using `customer_id`.
- `sequence_by`: establishes the logical order of CDC events using `sequence_num`.
- `apply_as_deletes`: identifies delete operations.
- `except_column_list`: excludes technical CDC fields from the customer history.
- `stored_as_scd_type=2`: maintains historical versions of customer records.

## 5. Execution Results

The pipeline completed successfully.

The following query was used to inspect the customer history:

```sql
SELECT
    customer_id,
    customer_segment,
    __START_AT,
    __END_AT
FROM retail.silver.customers_out_of_order_scd2
WHERE customer_id = 'CUST004'
ORDER BY __START_AT;
```

### Historical versions

| Customer ID | Segment | Start | End |
|---|---|---:|---:|
| CUST004 | REGULAR | 1 | 2 |
| CUST004 | PREMIUM | 2 | 3 |
| CUST004 | VIP | 3 | NULL |

The resulting history follows the logical sequence, even