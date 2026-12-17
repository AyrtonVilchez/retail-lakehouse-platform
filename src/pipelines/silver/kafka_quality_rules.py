
# Kafka Silver data quality rules

QUALITY_RULES = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_event_timestamp": "event_timestamp IS NOT NULL",
    "valid_store_id": "store_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_quantity": "quantity IS NOT NULL AND quantity > 0",
    "valid_unit_price": "unit_price IS NOT NULL AND unit_price >= 0",
    "valid_total_amount": (
        "total_amount IS NOT NULL AND total_amount >= 0"
    ),
    "valid_currency": "currency = 'PEN'",
    "valid_total_calculation": (
        "ABS(total_amount - (quantity * unit_price)) < 0.01"
    ),
}

VALID_RECORD_CONDITION = " AND ".join(
    f"({rule})" for rule in QUALITY_RULES.values()
)
