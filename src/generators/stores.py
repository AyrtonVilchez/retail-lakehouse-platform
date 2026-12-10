
"""
Synthetic retail store data generator.
"""

import random
from datetime import date

import pandas as pd
from faker import Faker

from src.generators.config import (
    STORES_COUNT,
    DATA_OUTPUT_DIR,
    RANDOM_SEED,
    COUNTRY,
)

# Reproducible random generation
random.seed(RANDOM_SEED)

fake = Faker("es")
fake.seed_instance(RANDOM_SEED)

REFERENCE_DATE = date(2026, 12, 9)

# Peruvian cities and their regions
PERU_CITIES = [
    ("Lima", "Lima"),
    ("Arequipa", "Arequipa"),
    ("Trujillo", "La Libertad"),
    ("Chiclayo", "Lambayeque"),
    ("Piura", "Piura"),
    ("Cusco", "Cusco"),
    ("Huancayo", "Junin"),
    ("Iquitos", "Loreto"),
    ("Tacna", "Tacna"),
    ("Puno", "Puno"),
    ("Chimbote", "Ancash"),
    ("Ica", "Ica"),
    ("Cajamarca", "Cajamarca"),
    ("Ayacucho", "Ayacucho"),
    ("Pucallpa", "Ucayali"),
    ("Tarapoto", "San Martin"),
    ("Huaraz", "Ancash"),
    ("Moquegua", "Moquegua"),
    ("Tumbes", "Tumbes"),
    ("Huanuco", "Huanuco"),
]

STORE_TYPES = [
    "Supermarket",
    "Hypermarket",
    "Convenience",
]


def generate_stores(count: int = STORES_COUNT) -> pd.DataFrame:
    """Generate synthetic retail store records."""

    stores = []

    for index in range(1, count + 1):

        city, state = PERU_CITIES[(index - 1) % len(PERU_CITIES)]

        opening_date = fake.date_between(
            start_date=date(2010, 1, 1),
            end_date=REFERENCE_DATE,
        )

        stores.append({
            "store_id": f"STORE{index:04d}",
            "store_name": f"RetailMart {city} {index:03d}",
            "store_type": random.choice(STORE_TYPES),
            "city": city,
            "state": state,
            "country": COUNTRY,
            "postal_code": f"{random.randint(10000, 99999)}",
            "opening_date": opening_date,
            "square_meters": random.randint(100, 10000),
            "manager_name": fake.name(),
            "is_active": random.choice([True, False]),
        })

    return pd.DataFrame(stores)


def main():
    """Generate and save store data."""

    output_file = DATA_OUTPUT_DIR / "Stores.csv"

    stores_df = generate_stores()

    stores_df.to_csv(
        output_file,
        index=False,
        encoding="utf-8",
    )

    print("=" * 50)
    print("STORE DATA GENERATION")
    print("=" * 50)
    print(f"Records generated: {len(stores_df)}")
    print(f"Unique store IDs: {stores_df['store_id'].nunique()}")
    print(f"Unique cities: {stores_df['city'].nunique()}")
    print(f"Output file: {output_file}")
    print("\nSample records:")
    print(stores_df.head(5).to_string(index=False))
    print("\nStore generation completed successfully.")


if __name__ == "__main__":
    main()
