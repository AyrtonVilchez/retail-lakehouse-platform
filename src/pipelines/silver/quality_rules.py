
# Basic Silver data quality rules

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

# Combined condition used to identify valid records.
VALID_RECORD_CONDITION = " AND ".join(
    f"({rule})" for rule in QUALITY_RULES.values()
)
