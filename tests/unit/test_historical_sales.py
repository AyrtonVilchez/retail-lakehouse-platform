
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
import pytest

from src.generators.config import DATA_OUTPUT_DIR
from src.generators.historical_sales import generate_historical_sales


@pytest.fixture
def master_data():
    customers = pd.read_csv(DATA_OUTPUT_DIR / "Customers.csv")
    products = pd.read_csv(DATA_OUTPUT_DIR / "Products.csv")
    stores = pd.read_csv(DATA_OUTPUT_DIR / "Stores.csv")

    return customers, products, stores


@pytest.fixture
def sales_data(master_data):
    customers, products, stores = master_data

    return generate_historical_sales(
        customers=customers,
        products=products,
        stores=stores,
        count=500,
    )


def test_generate_expected_number_of_sales(sales_data):
    assert len(sales_data) == 500


def test_sales_have_no_null_values(sales_data):
    assert sales_data.isnull().sum().sum() == 0


def test_sales_preserve_referential_integrity(sales_data, master_data):
    customers, products, stores = master_data

    assert sales_data["customer_id"].isin(customers["customer_id"]).all()
    assert sales_data["product_id"].isin(products["product_id"]).all()
    assert sales_data["store_id"].isin(stores["store_id"]).all()


def test_sales_respect_master_data_dates(sales_data, master_data):
    customers, products, stores = master_data

    sales_dates = pd.to_datetime(sales_data["transaction_date"])

    customer_dates = customers.set_index("customer_id")["registration_date"]
    product_dates = products.set_index("product_id")["created_at"]
    store_dates = stores.set_index("store_id")["opening_date"]

    assert (
        sales_dates >= pd.to_datetime(
            sales_data["customer_id"].map(customer_dates)
        )
    ).all()

    assert (
        sales_dates >= pd.to_datetime(
            sales_data["product_id"].map(product_dates)
        )
    ).all()

    assert (
        sales_dates >= pd.to_datetime(
            sales_data["store_id"].map(store_dates)
        )
    ).all()


def test_transaction_headers_are_consistent(sales_data):
    grouped = sales_data.groupby("transaction_id")

    header_columns = [
        "transaction_date",
        "transaction_time",
        "customer_id",
        "store_id",
        "payment_method",
        "sales_channel",
        "transaction_status",
    ]

    for column in header_columns:
        assert (grouped[column].nunique() == 1).all()


def test_basket_size_is_between_one_and_five(sales_data):
    basket_sizes = sales_data.groupby("transaction_id").size()

    assert basket_sizes.between(1, 5).all()

    assert not sales_data.duplicated(
        ["transaction_id", "product_id"]
    ).any()


def test_monetary_calculations_are_correct(sales_data):
    for _, row in sales_data.iterrows():
        unit_price_cents = int(
            Decimal(str(row["unit_price"])) * 100
        )

        gross_cents = int(row["quantity"]) * unit_price_cents

        discount_cents = int(
            (
                Decimal(gross_cents)
                * Decimal(str(row["discount_percent"]))
                / Decimal(100)
            ).quantize(
                Decimal("1"),
                rounding=ROUND_HALF_UP,
            )
        )

        expected_discount = discount_cents / 100
        expected_total = (gross_cents - discount_cents) / 100

        assert round(row["discount_amount"], 2) == round(
            expected_discount, 2
        )

        assert round(row["total_amount"], 2) == round(
            expected_total, 2
        )


def test_sales_use_valid_business_values(sales_data):
    assert sales_data["quantity"].between(1, 10).all()

    assert sales_data["discount_percent"].isin(
        [0, 5, 10, 15, 20]
    ).all()

    assert sales_data["payment_method"].isin(
        ["CASH", "CREDIT_CARD", "DEBIT_CARD", "DIGITAL_WALLET"]
    ).all()

    assert sales_data["sales_channel"].isin(
        ["STORE", "ONLINE"]
    ).all()

    assert sales_data["transaction_status"].isin(
        ["COMPLETED", "CANCELLED", "PENDING"]
    ).all()

    assert sales_data["currency"].eq("PEN").all()
