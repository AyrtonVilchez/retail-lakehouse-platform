
import pandas as pd

from src.generators.customers import generate_customers
from src.generators.products import generate_products
from src.generators.stores import generate_stores
from src.generators.cdc_events import generate_cdc_events
from src.generators.cdc_out_of_order import generate_out_of_order_events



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


def test_generate_cdc_events(tmp_path):
    file_path = generate_cdc_events(output_dir=tmp_path)

    assert file_path.exists()

    df = pd.read_csv(file_path)

    expected_columns = [
        "customer_id",
        "customer_name",
        "email",
        "city",
        "customer_segment",
        "operation",
        "sequence_num",
    ]

    assert list(df.columns) == expected_columns
    assert len(df) == 6

    assert df["sequence_num"].is_unique
    assert sorted(df["sequence_num"].tolist()) == [1, 2, 3, 4, 5, 6]

    assert set(df["operation"].unique()) == {
        "INSERT",
        "UPDATE",
        "DELETE",
    }

    assert df["operation"].value_counts().to_dict() == {
        "INSERT": 3,
        "UPDATE": 2,
        "DELETE": 1,
    }

    customer_sequences = df.groupby("customer_id")["sequence_num"]

    assert customer_sequences.apply(
        lambda sequences: sequences.is_monotonic_increasing
    ).all()


def test_generate_out_of_order_events(tmp_path):
    output_dir = tmp_path / "cdc_out_of_order"

    generate_out_of_order_events(output_dir)

    output_file = output_dir / "customers_cdc_out_of_order.csv"

    assert output_file.exists()

    df = pd.read_csv(output_file)

    assert len(df) == 3
    assert list(df.columns) == [
        "customer_id",
        "customer_name",
        "email",
        "city",
        "customer_segment",
        "operation",
        "sequence_num",
        "arrival_order"
    ]

    assert df["customer_id"].nunique() == 1
    assert df["customer_id"].iloc[0] == "CUST004"

    assert df["sequence_num"].tolist() == [3, 1, 2]
    assert df["arrival_order"].tolist() == [1, 2, 3]

    assert df["operation"].tolist() == [
        "UPDATE",
        "INSERT",
        "UPDATE"
    ]

    assert df["customer_segment"].tolist() == [
        "VIP",
        "REGULAR",
        "PREMIUM"
    ]
