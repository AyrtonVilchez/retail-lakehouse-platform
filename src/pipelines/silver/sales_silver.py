
from pyspark import pipelines as dp
from pyspark.sql import functions as F


SOURCE_TABLE = "retail.bronze.historical_sales"


# Reglas individuales de calidad
QUALITY_RULES = {
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_transaction_date": "transaction_date IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_store_id": "store_id IS NOT NULL",
    "valid_quantity": "quantity IS NOT NULL AND quantity > 0",
    "valid_unit_price": "unit_price IS NOT NULL AND unit_price >= 0",
    "valid_discount": (
        "discount_percent IS NOT NULL "
        "AND discount_percent BETWEEN 0 AND 100"
    ),
    "valid_total_amount": (
        "total_amount IS NOT NULL AND total_amount >= 0"
    ),
    "valid_payment_method": (
        "payment_method IN "
        "('CASH', 'CREDIT_CARD', 'DEBIT_CARD', 'DIGITAL_WALLET')"
    ),
    "valid_sales_channel": (
        "sales_channel IN ('ONLINE', 'STORE')"
    ),
    "valid_transaction_status": (
        "transaction_status IN ('CANCELLED', 'COMPLETED', 'PENDING')"
    ),
    "valid_currency": "currency = 'PEN'",
}


# Condición combinada para separar registros válidos e inválidos.
VALID_RECORD_CONDITION = " AND ".join(
    f"({rule})" for rule in QUALITY_RULES.values()
)


@dp.materialized_view(name="sales_silver")
@dp.expect_all_or_drop(QUALITY_RULES)
def sales_silver():
    """
    Silver layer:
    Keeps only records that satisfy all data quality rules.
    """
    return spark.read.table(SOURCE_TABLE)


@dp.materialized_view(name="sales_quarantine")
def sales_quarantine():
    """
    Quarantine layer:
    Preserves records that fail at least one quality rule.
    """
    source_df = spark.read.table(SOURCE_TABLE)

    valid_condition = F.coalesce(
        F.expr(VALID_RECORD_CONDITION),
        F.lit(False)
    )

    return source_df.filter(~valid_condition)
