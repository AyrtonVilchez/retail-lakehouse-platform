# Sales Silver Pipeline — Lakeflow Spark Declarative Pipelines

## 1. Overview

This implementation uses Databricks Lakeflow Spark Declarative Pipelines to transform historical retail sales data from Bronze to Silver.

The pipeline applies data quality rules through Expectations and separates invalid records into a quarantine dataset.

## 2. Architecture

**Source:**
- `retail.bronze.historical_sales`

**Output datasets:**
- `retail.silver.sales_silver`
- `retail.silver.sales_quarantine`

The Silver dataset contains valid records, while the quarantine dataset preserves records that fail one or more quality rules.

## 3. Data Quality Expectations

The pipeline implements 13 quality rules:

1. Valid transaction ID.
2. Valid transaction date.
3. Valid customer ID.
4. Valid product ID.
5. Valid store ID.
6. Valid quantity.
7. Valid unit price.
8. Valid discount percentage.
9. Valid total amount.
10. Valid payment method.
11. Valid sales channel.
12. Valid transaction status.
13. Valid currency.

The `@dp.expect_all_or_drop` decorator applies these rules to the Silver dataset.

Records that fail at least one rule are excluded from Silver and captured separately in quarantine.

## 4. Implementation

The pipeline is developed in Python using:

`from pyspark import pipelines as dp`

Materialized views are used to define the Silver and quarantine datasets.

The pipeline is configured in Databricks using Serverless compute and the Advanced product edition.

## 5. Validation Results

Initial execution:

| Dataset | Records |
|---|---:|
| Bronze | 100,000 |
| Silver | 100,000 |
| Quarantine | 0 |

Controlled data quality test:

A record with `quantity = 0` was inserted into Bronze.

| Dataset | Records |
|---|---:|
| Silver | 100,000 |
| Quarantine | 1 |

The invalid record was correctly identified by the `valid_quantity` rule and preserved in quarantine.

After the test, the temporary record was deleted and the pipeline was refreshed to restore the original dataset.

## 6. Key Learnings

- Build declarative data pipelines using PySpark.
- Transform Bronze datasets into Silver materialized views.
- Apply data quality Expectations.
- Separate valid and invalid records.
- Validate quality rules with controlled test records.
- Execute and monitor pipelines in Databricks.