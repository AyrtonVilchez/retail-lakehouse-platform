
"""Configuration for the Retail Gold dimensional model."""

# Unity Catalog
CATALOG = "retail"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze"

# Source tables
SOURCE_TABLES = {
    "sales": f"{CATALOG}.{SILVER_SCHEMA}.sales_silver_enriched",
    "customers": f"{CATALOG}.{BRONZE_SCHEMA}.customers",
    "products": f"{CATALOG}.{BRONZE_SCHEMA}.products",
    "stores": f"{CATALOG}.{BRONZE_SCHEMA}.stores",
}

# Gold dimension and fact tables
GOLD_TABLES = {
    "fact_sales": f"{CATALOG}.{GOLD_SCHEMA}.fact_sales",
    "dim_customer": f"{CATALOG}.{GOLD_SCHEMA}.dim_customer",
    "dim_product": f"{CATALOG}.{GOLD_SCHEMA}.dim_product",
    "dim_store": f"{CATALOG}.{GOLD_SCHEMA}.dim_store",
    "dim_date": f"{CATALOG}.{GOLD_SCHEMA}.dim_date",
}

# Date dimension boundaries
DATE_DIMENSION_START = "2021-01-01"
DATE_DIMENSION_END = "2026-12-31"

# Fact table grain:
# One row per product within a sales transaction.
FACT_GRAIN = ["transaction_id", "product_id"]

# Business rule for effective sales
EFFECTIVE_SALES_STATUS = "COMPLETED"
