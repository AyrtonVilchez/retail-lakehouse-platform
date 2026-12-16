
from datetime import datetime
from src.streaming.sales_producer import generate_sales_event


def test_generate_sales_event_structure():
    event = generate_sales_event()

    expected_fields = {
        "event_id",
        "event_timestamp",
        "store_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "currency",
    }

    assert set(event.keys()) == expected_fields


def test_generate_sales_event_unique_id():
    event_1 = generate_sales_event()
    event_2 = generate_sales_event()

    assert event_1["event_id"] != event_2["event_id"]


def test_generate_sales_event_timestamp():
    event = generate_sales_event()

    timestamp = datetime.fromisoformat(event["event_timestamp"])

    assert timestamp.tzinfo is not None


def test_generate_sales_event_business_values():
    event = generate_sales_event()

    assert event["quantity"] > 0
    assert event["unit_price"] > 0
    assert event["total_amount"] == event["quantity"] * event["unit_price"]
    assert event["currency"] == "PEN"
