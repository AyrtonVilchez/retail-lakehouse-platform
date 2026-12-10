
import pandas as pd

from src.generators.customers import generate_customers
from src.generators.products import generate_products
from src.generators.stores import generate_stores


def test_generate_customers():
    df = generate_customers(count=100)

    assert len(df) == 100
    assert df["customer_id"].is_unique
    assert df["email"].is_unique
    assert df.notnull().all().all()

    registration_dates = pd.to_datetime(df["registration_date"])
    updated_dates = pd.to_datetime(df["updated_at"])

    assert (registration_dates <= updated_dates).all()


def test_generate_products():
    df = generate_products(count=50)

    assert len(df) == 50
    assert df["product_id"].is_unique
    assert df["sku"].is_unique
    assert df.notnull().all().all()

    assert (df["unit_cost"] > 0).all()
    assert (df["unit_price"] > df["unit_cost"]).all()

    created_dates = pd.to_datetime(df["created_at"])
    updated_dates = pd.to_datetime(df["updated_at"])

    assert (created_dates <= updated_dates).all()


def test_generate_stores():
    df = generate_stores(count=10)

    assert len(df) == 10
    assert df["store_id"].is_unique
    assert df.notnull().all().all()

    assert (df["square_meters"] > 0).all()
    assert (df["country"] == "Peru").all()

    opening_dates = pd.to_datetime(df["opening_date"])

    assert (opening_dates <= pd.Timestamp("2026-12-09")).all()
