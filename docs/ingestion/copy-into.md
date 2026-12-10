
# Historical Data Ingestion with COPY INTO

## 1. Overview

The historical ingestion process loads synthetic retail CSV datasets from a Unity Catalog Volume into Delta tables in the Bronze layer.

The ingestion mechanism is Databricks COPY INTO.

## 2. Source Storage

Unity Catalog Volume:

`/Volumes/retail/bronze/raw/`

Source files:

| File | Records |
|---|---:|
| Customers.csv | 10,000 |
| Products.csv | 1,000 |
| Stores.csv | 20 |
| Historical_Sales.csv | 100,000 |
| **Total** | **111,020** |

## 3. Target Tables

Catalog: `retail`

Schema: `bronze`

| Source file | Target table |
|---|---|
| Customers.csv | retail.bronze.customers |
| Products.csv | retail.bronze.products |
| Stores.csv | retail.bronze.stores |
| Historical_Sales.csv | retail.bronze.historical_sales |

All target tables use Delta format.

## 4. Ingestion Method

Databricks COPY INTO was used to load the CSV files into their corresponding Bronze tables.

CSV format options included:

- Header enabled.
- Schema inference enabled where appropriate.
- Explicit date and timestamp formats.
- Destination schemas defined with appropriate data types.

Numeric precision was considered when loading product prices and monetary amounts. Financial values are stored using DECIMAL types.

## 5. Data Validation

The following record counts were verified:

| Table | Loaded records |
|---|---:|
| customers | 10,000 |
| products | 1,000 |
| stores | 20 |
| historical_sales | 100,000 |
| **Total** | **111,020** |

Additional validation included:

- Delta table metadata.
- Historical sales metrics.
- Transaction counts.
- Customer, product and store references.

## 6. Idempotency

The same COPY INTO statements were executed again using the same source files.

The record counts remained unchanged.

This verified that COPY INTO skipped previously loaded files during normal execution and did not duplicate their records.

## 7. Result

The historical datasets were successfully loaded into the Databricks Bronze layer.

The platform is ready for the next ingestion stage: incremental ingestion with Auto Loader.
