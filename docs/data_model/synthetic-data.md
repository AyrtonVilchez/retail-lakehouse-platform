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

## 9. Next Steps

The next implementation phase will generate historical sales transactions and prepare the datasets for ingestion into Databricks using Delta Lake and `COPY INTO`.