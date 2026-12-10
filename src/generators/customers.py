
"""
Synthetic customer data generator.
"""

import random
from datetime import date, datetime, time
from pathlib import Path

import pandas as pd
from faker import Faker

from src.generators.config import (
    CUSTOMERS_COUNT,
    DATA_OUTPUT_DIR,
    RANDOM_SEED,
    COUNTRY,
)

# Reproducible random generation
random.seed(RANDOM_SEED)

fake = Faker("es")
fake.seed_instance(RANDOM_SEED)

# Fixed reference date for reproducibility
REFERENCE_DATE = date(2026, 12, 9)


def generate_customers(count: int = CUSTOMERS_COUNT) -> pd.DataFrame:
    """Generate synthetic retail customer records."""

    customers = []

    for index in range(1, count + 1):
        first_name = fake.first_name()
        last_name = fake.last_name()

        registration_date = fake.date_between(
            start_date=date(2020, 1, 1),
            end_date=REFERENCE_DATE,
        )

        birth_date = fake.date_between(
            start_date=date(1940, 12, 10),
            end_date=REFERENCE_DATE.replace(year=REFERENCE_DATE.year - 18),
        )

        updated_at = fake.date_time_between_dates(
            datetime_start=datetime.combine(
                registration_date, time.min
            ),
            datetime_end=datetime.combine(
                REFERENCE_DATE, time.max
            ),
        )

        customers.append({
            "customer_id": f"CUST{index:06d}",
            "first_name": first_name,
            "last_name": last_name,
            "email": fake.unique.email(),
            "phone": fake.phone_number(),
            "gender": random.choice(["Male", "Female", "Other"]),
            "birth_date": birth_date,
            "city": fake.city(),
            "state": fake.state(),
            "country": COUNTRY,
            "registration_date": registration_date,
            "customer_segment": random.choice([
                "Regular",
                "Premium",
                "VIP",
            ]),
            "is_active": random.choice([True, False]),
            "updated_at": updated_at,
        })

    return pd.DataFrame(customers)


def main():
    """Generate and save customer data."""

    output_file = DATA_OUTPUT_DIR / "Customers.csv"

    customers_df = generate_customers()

    customers_df.to_csv(
        output_file,
        index=False,
        encoding="utf-8",
    )

    print("=" * 50)
    print("CUSTOMER DATA GENERATION")
    print("=" * 50)
    print(f"Records generated: {len(customers_df)}")
    print(f"Unique customer IDs: {customers_df['customer_id'].nunique()}")
    print(f"Unique emails: {customers_df['email'].nunique()}")
    print(f"Output file: {output_file}")
    print("\nSample records:")
    print(customers_df.head(5).to_string(index=False))
    print("\nCustomer generation completed successfully.")


if __name__ == "__main__":
    main()
