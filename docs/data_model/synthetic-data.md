# Synthetic Master Data

## 1. Overview

This project uses synthetic retail data to simulate the operations of a Peruvian supermarket company called **RetailMart**.

The datasets are generated using Python and the Faker library. They provide realistic sample data for developing and testing the Retail Lakehouse Platform.

All datasets are fictional and do not contain real customer or business information.

## 2. Master Datasets

| Dataset | Records | Description |
|---|---:|---|
| Customers.csv | 10,000 | Customer master data |
| Products.csv | 1,000 | Product catalog |
| Stores.csv | 20 | Retail store information |

## 3. Customers Dataset

**File:** `data/samples/Customers.csv`

Contains customer information.

Main attributes:
- `customer_id`: Unique customer identifier.
- `first_name`: Customer first name.
- `last_name`: Customer last name.
- `email`: Unique email address.
- `phone`: Customer phone number.
- `birth_date`: Customer date of birth.
- `gender`: Customer gender.
- `city`: Customer city.
- `country`: Customer country.
- `registration_date`: Customer registration date.
- `updated_at`: Last record update timestamp.

Quality rules:
- Customer IDs must be unique.
- Email addresses must be unique.
- Mandatory attributes cannot be null.
- Registration dates must not be later than update timestamps.
- Customers must be at least 18 years old.

## 4. Products Dataset

**File:** `data/samples/Products.csv`

Contains the retail product catalog.

Main attributes:
- `product_id`: Unique product identifier.
- `sku`: Stock Keeping Unit.
- `product_name`: Product name.
- `category`: Product category.
- `subcategory`: Product subcategory.
- `unit_cost`: Product acquisition cost.
- `unit_price`: Retail selling price.
- `created_at`: Product creation timestamp.
- `updated_at`: Last update timestamp.

Quality rules:
- Product IDs must be unique.
- SKUs must be unique.
- Mandatory attributes cannot be null.
- Unit cost must be positive.
- Unit price must be greater than unit cost.
- Creation timestamps must not be later than update timestamps.

## 5. Stores Dataset

**File:** `data/samples/Stores.csv`

Contains information about RetailMart stores across Peru.

Main attributes:
- `store_id`: Unique store identifier.
- `store_name`: Store name.
- `store_type`: Store format.
- `city`: Store city.
- `region`: Geographic region.
- `country`: Country.
- `square_meters`: Store sales area.
- `opening_date`: Store opening date.

Quality rules:
- Store IDs must be unique.
- Mandatory attributes cannot be null.
- Store area must be positive.
- All stores must belong to Peru.
- Opening dates cannot be in the future.

## 6. Generation Configuration

Dataset generation is centralized in:

`src/generators/config.py`

The configuration defines:
- Random seed: `42`.
- Country: Peru.
- Currency: PEN.
- Customers: 10,000.
- Products: 1,000.
- Stores: 20.
- Historical sales target: 100,000 records.

## 7. Technology Stack

- Python
- Faker
- Pandas
- Pytest

## 8. Data Quality Testing

Automated unit tests are implemented in:

`tests/unit/test_data_generators.py`

The tests validate record counts, uniqueness, null values, and business rules for each master dataset.

Run the tests with:

```powershell
python -m pytest tests/unit/ -v
```

## 9. Historical Sales

### Overview

The Historical Sales dataset contains 100,000 synthetic retail sales lines covering the period from January 1, 2021, to December 8, 2026.

Each row represents one product line within a customer transaction. A transaction can contain multiple products, meaning multiple rows may share the same transaction_id.

### Dataset Statistics

| Metric | Value |
|---|---:|
| Sales lines | 100,000 |
| Unique transactions | 33,336 |
| Average basket size | ~3 products |
| Historical start date | 2021-01-01 |
| Historical end date | 2026-12-08 |
| Currency | PEN |

### Schema

| Column | Description |
|---|---|
| transaction_id | Unique transaction identifier |
| transaction_date | Transaction date |
| transaction_time | Transaction time |
| customer_id | Customer reference |
| product_id | Product reference |
| store_id | Store reference |
| quantity | Units purchased |
| unit_price | Product selling price |
| discount_percent | Applied discount percentage |
| discount_amount | Monetary discount |
| total_amount | Final line amount |
| payment_method | Payment method |
| sales_channel | STORE or ONLINE |
| transaction_status | COMPLETED, CANCELLED or PENDING |
| currency | Transaction currency (PEN) |

### Business Rules

- Each transaction contains between 1 and 5 distinct products.
- Transaction headers are consistent across all lines belonging to the same transaction.
- Customer registration date must be earlier than or equal to the transaction date.
- Product creation date must be earlier than or equal to the transaction date.
- Store opening date must be earlier than or equal to the transaction date.
- Quantity ranges from 1 to 10.
- Discounts are 0%, 5%, 10%, 15% or 20%.
- Monetary calculations use decimal arithmetic and ROUND_HALF_UP rounding.
- All monetary values are expressed in Peruvian soles (PEN).
- Customer, product and store references must exist in their respective master datasets.

### Data Quality

The dataset was validated for:

- Referential integrity.
- Historical date consistency.
- Product price consistency.
- Monetary calculation accuracy.
- Transaction header consistency.
- Basket size constraints.
- Null values and business rules.

Automated validation is implemented in:

`tests/unit/test_historical_sales.py`

## 10. Next Steps

The next implementation phase will prepare the datasets for ingestion into Databricks using Delta Lake and `COPY INTO`.