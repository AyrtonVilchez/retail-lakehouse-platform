
"""
Synthetic retail product data generator.
"""

import random
from datetime import date, datetime, time

import pandas as pd
from faker import Faker

from src.generators.config import (
    PRODUCTS_COUNT,
    DATA_OUTPUT_DIR,
    RANDOM_SEED,
)

# Reproducible random generation
random.seed(RANDOM_SEED)

fake = Faker("es")
fake.seed_instance(RANDOM_SEED)

REFERENCE_DATE = date(2026, 12, 9)

# Product categories and subcategories
PRODUCT_CATEGORIES = {
    "Food": ["Dairy", "Bakery", "Meat", "Beverages", "Snacks"],
    "Electronics": ["Computers", "Audio", "Accessories", "Televisions"],
    "Clothing": ["Men", "Women", "Children", "Footwear"],
    "Home": ["Furniture", "Kitchen", "Decoration", "Cleaning"],
    "Personal Care": ["Skincare", "Haircare", "Hygiene", "Cosmetics"],
}


def generate_products(count: int = PRODUCTS_COUNT) -> pd.DataFrame:
    """Generate synthetic retail product records."""

    products = []

    for index in range(1, count + 1):

        category = random.choice(list(PRODUCT_CATEGORIES.keys()))
        subcategory = random.choice(PRODUCT_CATEGORIES[category])

        unit_cost = round(random.uniform(2, 500), 2)

        markup = random.uniform(1.15, 2.50)
        unit_price = round(unit_cost * markup, 2)

        created_date = fake.date_between(
            start_date=date(2021, 1, 1),
            end_date=REFERENCE_DATE,
        )

        updated_at = fake.date_time_between_dates(
            datetime_start=datetime.combine(created_date, time.min),
            datetime_end=datetime.combine(REFERENCE_DATE, time.max),
        )

        products.append({
            "product_id": f"PROD{index:06d}",
            "sku": f"SKU{index:08d}",
            "product_name": f"{fake.word().capitalize()} {subcategory}",
            "category": category,
            "subcategory": subcategory,
            "brand": fake.company(),
            "unit_cost": unit_cost,
            "unit_price": unit_price,
            "supplier": fake.company(),
            "is_active": random.choice([True, False]),
            "created_at": datetime.combine(created_date, time.min),
            "updated_at": updated_at,
        })

    return pd.DataFrame(products)


def main():
    """Generate and save product data."""

    output_file = DATA_OUTPUT_DIR / "Products.csv"

    products_df = generate_products()

    products_df.to_csv(
        output_file,
        index=False,
        encoding="utf-8",
    )

    print("=" * 50)
    print("PRODUCT DATA GENERATION")
    print("=" * 50)
    print(f"Records generated: {len(products_df)}")
    print(f"Unique product IDs: {products_df['product_id'].nunique()}")
    print(f"Unique SKUs: {products_df['sku'].nunique()}")
    print(f"Output file: {output_file}")
    print("\nSample records:")
    print(products_df.head(5).to_string(index=False))
    print("\nProduct generation completed successfully.")


if __name__ == "__main__":
    main()
