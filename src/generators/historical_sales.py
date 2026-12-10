
import random
from decimal import Decimal, ROUND_HALF_UP
from datetime import date, time, timedelta

import pandas as pd

from src.generators.config import (
    CURRENCY,
    RANDOM_SEED,
    HISTORICAL_SALES_COUNT,
)

START_DATE = date(2021, 1, 1)
END_DATE = date(2026, 12, 8)

PAYMENT_METHODS = [
    "CASH",
    "CREDIT_CARD",
    "DEBIT_CARD",
    "DIGITAL_WALLET",
]

SALES_CHANNELS = ["STORE", "ONLINE"]

TRANSACTION_STATUSES = [
    "COMPLETED",
    "CANCELLED",
    "PENDING",
]


def generate_historical_sales(
    customers: pd.DataFrame,
    products: pd.DataFrame,
    stores: pd.DataFrame,
    count: int = HISTORICAL_SALES_COUNT,
) -> pd.DataFrame:
    """Generate synthetic historical retail sales lines."""

    if customers.empty or products.empty or stores.empty:
        raise ValueError("Master datasets cannot be empty.")

    if count <= 0:
        raise ValueError("Count must be greater than zero.")

    rng = random.Random(RANDOM_SEED)

    customers = customers.copy()
    products = products.copy()
    stores = stores.copy()

    customers["registration_date"] = pd.to_datetime(
        customers["registration_date"]
    ).dt.date

    products["created_at"] = pd.to_datetime(
        products["created_at"]
    ).dt.date

    stores["opening_date"] = pd.to_datetime(
        stores["opening_date"]
    ).dt.date

    sales = []
    generated_lines = 0
    transaction_number = 0

    minimum_product_date = products["created_at"].min()

    while generated_lines < count:
        customer = customers.iloc[
            rng.randrange(len(customers))
        ]

        store = stores.iloc[
            rng.randrange(len(stores))
        ]

        minimum_date = max(
            START_DATE,
            customer["registration_date"],
            store["opening_date"],
            minimum_product_date,
        )

        if minimum_date > END_DATE:
            raise ValueError("No valid transaction date exists.")

        days_range = (END_DATE - minimum_date).days

        transaction_date = minimum_date + timedelta(
            days=rng.randint(0, days_range)
        )

        eligible_products = products[
            products["created_at"] <= transaction_date
        ]

        if eligible_products.empty:
            continue

        remaining_lines = count - generated_lines

        basket_size = min(
            rng.randint(1, 5),
            remaining_lines,
            len(eligible_products),
        )

        basket = eligible_products.sample(
            n=basket_size,
            replace=False,
            random_state=rng.randint(0, 2**32 - 1),
        )

        transaction_number += 1

        transaction_id = f"TXN{transaction_number:09d}"

        transaction_time = time(
            hour=rng.randint(8, 21),
            minute=rng.randint(0, 59),
            second=rng.randint(0, 59),
        )

        payment_method = rng.choice(PAYMENT_METHODS)
        sales_channel = rng.choice(SALES_CHANNELS)
        transaction_status = rng.choice(TRANSACTION_STATUSES)

        for _, product in basket.iterrows():
            quantity = rng.randint(1, 10)

            unit_price_decimal = Decimal(
                str(product["unit_price"])
            ).quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP,
            )

            unit_price_cents = int(unit_price_decimal * 100)

            discount_percent = rng.choice(
                [0, 0, 0, 5, 10, 15, 20]
            )

            gross_cents = quantity * unit_price_cents

            discount_cents = int(
                (
                    Decimal(gross_cents)
                    * Decimal(discount_percent)
                    / Decimal(100)
                ).quantize(
                    Decimal("1"),
                    rounding=ROUND_HALF_UP,
                )
            )

            total_cents = gross_cents - discount_cents

            unit_price = float(unit_price_decimal)
            discount_amount = discount_cents / 100
            total_amount = total_cents / 100

            sales.append(
                {
                    "transaction_id": transaction_id,
                    "transaction_date": transaction_date.isoformat(),
                    "transaction_time": transaction_time.isoformat(),
                    "customer_id": customer["customer_id"],
                    "product_id": product["product_id"],
                    "store_id": store["store_id"],
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "discount_percent": discount_percent,
                    "discount_amount": discount_amount,
                    "total_amount": total_amount,
                    "payment_method": payment_method,
                    "sales_channel": sales_channel,
                    "transaction_status": transaction_status,
                    "currency": CURRENCY,
                }
            )

        generated_lines += basket_size

    return pd.DataFrame(sales)


def generate_historical_sales_csv() -> pd.DataFrame:
    """Load master datasets, generate sales and save the CSV."""

    from src.generators.config import DATA_OUTPUT_DIR

    customers = pd.read_csv(DATA_OUTPUT_DIR / "Customers.csv")
    products = pd.read_csv(DATA_OUTPUT_DIR / "Products.csv")
    stores = pd.read_csv(DATA_OUTPUT_DIR / "Stores.csv")

    sales_df = generate_historical_sales(
        customers=customers,
        products=products,
        stores=stores,
    )

    output_path = DATA_OUTPUT_DIR / "Historical_Sales.csv"

    sales_df.to_csv(output_path, index=False)

    print(f"Historical sales generated: {len(sales_df):,}")
    print(f"Unique transactions: {sales_df['transaction_id'].nunique():,}")
    print(f"Output: {output_path}")

    return sales_df


if __name__ == "__main__":
    generate_historical_sales_csv()
