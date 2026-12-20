
# Gold Dimensional Data Model

## 1. Overview

The Gold layer implements a dimensional model based on a Star Schema.
Its purpose is to provide a business-oriented structure for analytical
queries, reporting, and BI consumption.

The model is built using curated data from the Silver layer and
master data from the Bronze layer.

## 2. Architecture

The dimensional model contains five tables:

- fact_sales
- dim_customer
- dim_product
- dim_store
- dim_date

### Star Schema

fact_sales is the central fact table and connects to four dimensions:

- dim_customer through customer_key
- dim_product through product_key
- dim_store through store_key
- dim_date through date_key

## 3. Fact Table

### fact_sales

**Grain:** One row per product within a sales transaction.

Logical key:
- transaction_id
- product_id

Foreign keys:
- customer_key
- product_key
- store_key
- date_key

Degenerate dimension:
- transaction_id

Attributes:
- transaction_time
- transaction_status
- payment_method
- sales_channel
- currency

Measures:
- quantity
- unit_price
- discount_percent
- discount_amount
- total_amount

All transaction statuses are retained. Effective sales are calculated
using only records where transaction_status = 'COMPLETED'.

## 4. Dimensions

### dim_customer

Natural key: customer_id  
Surrogate key: customer_key

Contains customer identity, contact information, location,
registration date, customer segment, and active status.

### dim_product

Natural key: product_id  
Surrogate key: product_key

Contains product identifiers, descriptions, category, brand,
cost, price, supplier, and active status.

### dim_store

Natural key: store_id  
Surrogate key: store_key

Contains store identity, location, type, opening date,
dimensions, manager, and active status.

### dim_date

Primary key: date_key (YYYYMMDD)

Calendar range:
2021-01-01 to 2026-12-31

Attributes include year, quarter, month, week, day,
weekend indicator, and month boundaries.

## 5. Surrogate Key Strategy

Customer, product, and store dimensions use deterministic
64-bit surrogate keys generated with Spark xxhash64().

The natural keys are retained in each dimension.

This strategy provides stable keys across deterministic
reprocessing, subject to collision validation.

## 6. Slowly Changing Dimensions

SCD Type 1 and Type 2 are not implemented in this model.

Dimensions represent the current available master data.
Historical dimension tracking is outside the scope of this design.

## 7. Source Tables

| Gold table | Source |
|---|---|
| fact_sales | retail.silver.sales_silver_enriched |
| dim_customer | retail.bronze.customers |
| dim_product | retail.bronze.products |
| dim_store | retail.bronze.stores |
| dim_date | Generated calendar |

## 8. Business Rules

- All transaction statuses are retained in fact_sales.
- Effective sales calculations use COMPLETED transactions.
- Currency is retained as an attribute.
- transaction_time is stored separately from transaction_date.
- No separate time dimension is included.
- The fact grain is product-level within each transaction.
- Dimensions use surrogate and natural keys.
