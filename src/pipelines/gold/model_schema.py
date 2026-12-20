
"""Dimensional model definitions for the Retail Gold layer."""

# Dimension: Customer
DIM_CUSTOMER = {
    "table": "dim_customer",
    "surrogate_key": "customer_key",
    "natural_key": "customer_id",
    "columns": [
        "customer_key",
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "phone",
        "gender",
        "birth_date",
        "city",
        "state",
        "country",
        "registration_date",
        "customer_segment",
        "is_active",
        "updated_at",
    ],
}

# Dimension: Product
DIM_PRODUCT = {
    "table": "dim_product",
    "surrogate_key": "product_key",
    "natural_key": "product_id",
    "columns": [
        "product_key",
        "product_id",
        "sku",
        "product_name",
        "category",
        "subcategory",
        "brand",
        "unit_cost",
        "unit_price",
        "supplier",
        "is_active",
        "created_at",
        "updated_at",
    ],
}

# Dimension: Store
DIM_STORE = {
    "table": "dim_store",
    "surrogate_key": "store_key",
    "natural_key": "store_id",
    "columns": [
        "store_key",
        "store_id",
        "store_name",
        "store_type",
        "city",
        "state",
        "country",
        "postal_code",
        "opening_date",
        "square_meters",
        "manager_name",
        "is_active",
    ],
}

# Dimension: Date
DIM_DATE = {
    "table": "dim_date",
    "primary_key": "date_key",
    "columns": [
        "date_key",
        "full_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "month_short_name",
        "week_of_year",
        "day_of_week",
        "day_of_month",
        "day_of_year",
        "is_weekend",
        "is_month_start",
        "is_month_end",
    ],
}

# Fact: Sales
FACT_SALES = {
    "table": "fact_sales",
    "grain": "One row per product within a sales transaction.",
    "logical_key": ["transaction_id", "product_id"],
    "foreign_keys": [
        "customer_key",
        "product_key",
        "store_key",
        "date_key",
    ],
    "degenerate_dimensions": [
        "transaction_id",
    ],
    "attributes": [
        "transaction_time",
        "transaction_status",
        "payment_method",
        "sales_channel",
        "currency",
    ],
    "measures": [
        "quantity",
        "unit_price",
        "discount_percent",
        "discount_amount",
        "total_amount",
    ],
}
