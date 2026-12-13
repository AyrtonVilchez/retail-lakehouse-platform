# Silver Quality and Integration Testing

## 1. Overview

This document describes the testing strategy implemented for the Silver layer of the Retail Lakehouse Platform.

The objective is to validate:

- Basic data quality rules.
- Advanced Silver transformations.
- Dimensional references and temporal constraints.
- Financial calculations.
- Quality metrics.
- Silver and Quarantine classification.
- Data consistency across pipeline outputs.
- Integration with existing Lakeflow pipeline views.

Testing is performed in Databricks using Apache Spark and synthetic datasets. Integration tests read existing pipeline outputs without modifying production data.

## 2. Testing Architecture

Testing is organized into three Databricks notebooks:

```text
notebooks/
└── testing/
    ├── test_silver_quality_rules.py
    ├── test_silver_transformations.py
    └── test_silver_pipeline_integration.py
```

Relevant source modules:

```text
src/
└── pipelines/
    └── silver/
        ├── quality_rules.py
        ├── transformations.py
        └── sales_silver.py
```

### Component responsibilities

| Component | Responsibility |
|---|---|
| quality_rules.py | Defines Silver data quality rules |
| transformations.py | Implements advanced Silver transformations |
| sales_silver.py | Defines Lakeflow materialized views |
| test_silver_quality_rules.py | Tests basic quality rules |
| test_silver_transformations.py | Tests advanced transformations |
| test_silver_pipeline_integration.py | Validates existing Silver pipeline outputs |

### Transformation and pipeline separation

The advanced transformation logic was extracted into `transformations.py`.

This separation allows the transformation function `get_sales_with_dimensions()` to be tested independently using Spark DataFrames.

It also avoids importing `sales_silver.py` in regular Databricks notebooks, where Lakeflow pipeline decorators such as `@dp.expect_all_or_drop` are not available outside the pipeline execution context.

The Lakeflow pipeline continues to use the shared transformation function.

## 3. Silver Quality Rules Testing

The quality rules are centralized in `quality_rules.py`.

A total of 13 rules validate:

- Transaction identifiers.
- Transaction dates.
- Customer, product, and store identifiers.
- Quantity and unit price.
- Discount percentage.
- Total amount.
- Payment method.
- Sales channel.
- Transaction status.
- Currency.

### Test scenarios

The synthetic dataset contains 9 records:

- 1 valid record.
- 8 invalid records, each designed to violate a specific quality rule.

Additional tests verify NULL handling across six fields:

- transaction_date
- customer_id
- quantity
- unit_price
- discount_percent
- total_amount

### Results

| Validation | Result |
|---|---:|
| Quality rules | 13 |
| Synthetic records | 9 |
| Valid records | 1 |
| Invalid records | 8 |
| NULL scenarios | 6 |
| Individual rule evaluations | 13 |

All implemented assertions passed.

## 4. Advanced Silver Transformations Testing

Advanced transformations are implemented in `transformations.py`.

The function `get_sales_with_dimensions()` receives four DataFrames:

- Sales.
- Customers.
- Products.
- Stores.

It performs dimensional joins and evaluates advanced quality conditions.

### 4.1 Dimensional reference validation

The following conditions are evaluated:

- Customer must exist and the transaction must occur on or after the registration date.
- Product must exist and the transaction must occur on or after its creation date.
- Store must exist and the transaction must occur on or after its opening date.

Synthetic scenarios cover missing references and transactions occurring before dimension effective dates.

### 4.2 Financial calculations

Discount validation:

```python
round(
    quantity * unit_price * discount_percent / 100,
    2
) == discount_amount
```

Total amount validation:

```python
round(
    quantity * unit_price - discount_amount,
    2
) == total_amount
```

Synthetic scenarios verify valid calculations and incorrect discount and total amounts.

### 4.3 Advanced quality evaluation

The following flags are generated:

- valid_customer_reference
- valid_product_reference
- valid_store_reference
- valid_discount_amount
- valid_total_amount
- valid_advanced_quality

A record is considered valid only when all advanced conditions are satisfied.

## 5. Temporal Validation Tests

Three isolated scenarios were implemented:

| Scenario | Customer | Product | Store |
|---|---|---|---|
| Transaction before customer registration | Invalid | Valid | Valid |
| Transaction before product creation | Valid | Invalid | Valid |
| Transaction before store opening | Valid | Valid | Invalid |

All three scenarios were correctly identified and all assertions passed.

## 6. Data Quality Metrics Testing

The quality metrics reproduce the aggregation logic implemented in `sales_quality_metrics`.

The synthetic test dataset contains six transactions.

### Expected results

| Metric | Expected value |
|---|---:|
| total_records | 6 |
| valid_records | 1 |
| rejected_records | 5 |
| invalid_customer_reference | 1 |
| invalid_product_reference | 1 |
| invalid_store_reference | 1 |
| invalid_discount_amount | 1 |
| invalid_total_amount | 1 |

All metric assertions passed.

## 7. Silver and Quarantine Classification

The tests reproduce the filtering and normalization logic used by the pipeline.

### Silver enriched

Only records satisfying all advanced quality conditions are retained.

The following fields are normalized:

- payment_method
- sales_channel
- transaction_status
- currency

### Advanced quarantine

Records that fail at least one advanced quality condition are isolated.

### Test results

| Output | Records |
|---|---:|
| Silver enriched | 1 |
| Advanced quarantine | 5 |

Normalization was verified using synthetic values:

| Original | Normalized |
|---|---|
| card | CARD |
| online | ONLINE |
| completed | COMPLETED |
| pen | PEN |

All classification and normalization assertions passed.

## 8. Data Consistency Validation

Additional tests verify that transformation outputs preserve source records.

The following conditions were validated:

1. No source records are lost.
2. Silver and Quarantine outputs are mutually exclusive.
3. No duplicate transaction identifiers exist.

### Results

| Validation | Result |
|---|---|
| Source records | 6 |
| Silver records | 1 |
| Quarantine records | 5 |
| No records lost | Passed |
| No overlapping records | Passed |
| No duplicate transaction IDs | Passed |

## 9. Pipeline Integration Testing

Integration testing validates the existing Silver pipeline outputs in Databricks.

All tests are read-only and use the existing objects in `retail.silver`.

### 9.1 Object availability

The following five objects were discovered successfully:

- `ret