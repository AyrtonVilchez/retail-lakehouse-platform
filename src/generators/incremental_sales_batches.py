
import csv
import random
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from src.generators.config import PROJECT_ROOT, RANDOM_SEED

random.seed(RANDOM_SEED)

OUTPUT_DIR = PROJECT_ROOT / "data" / "samples" / "sales_batches"
CUSTOMERS_FILE = PROJECT_ROOT / "data" / "samples" / "Customers.csv"
PRODUCTS_FILE = PROJECT_ROOT / "data" / "samples" / "Products.csv"
STORES_FILE = PROJECT_ROOT / "data" / "samples" / "Stores.csv"

COLUMNS = [
    "transaction_id",
    "transaction_date",
    "transaction_time",
    "customer_id",
    "product_id",
    "store_id",
    "quantity",
    "unit_price",
    "discount_percent",
    "discount_amount",
    "total_amount",
    "payment_method",
    "sales_channel",
    "transaction_status",
    "currency",
]


def load_ids(file_path: Path, column: str) -> list[str]:
    with file_path.open("r", encoding="utf-8", newline="") as file:
        return [row[column] for row in csv.DictReader(file)]


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def generate_record(transaction_number: int, customers, products, stores):
    quantity = random.randint(1, 5)
    unit_price = Decimal(str(random.uniform(5, 800))).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    discount_percent = Decimal(str(random.choice([0, 5, 10, 15, 20])))

    gross_amount = unit_price * quantity
    discount_amount = money(gross_amount * discount_percent / 100)
    total_amount = money(gross_amount - discount_amount)

    transaction_date = date(2026, 11, 1) + timedelta(
        days=random.randint(0, 37)
    )

    return {
        "transaction_id": f"TXNADV{transaction_number:06d}",
        "transaction_date": transaction_date.isoformat(),
        "transaction_time": (
            f"{random.randint(8, 21):02d}:"
            f"{random.randint(0, 59):02d}:"
            f"{random.randint(0, 59):02d}"
        ),
        "customer_id": random.choice(customers),
        "product_id": random.choice(products),
        "store_id": random.choice(stores),
        "quantity": quantity,
        "unit_price": str(unit_price),
        "discount_percent": str(discount_percent),
        "discount_amount": str(discount_amount),
        "total_amount": str(total_amount),
        "payment_method": random.choice(
            ["CASH", "CREDIT_CARD", "DEBIT_CARD", "DIGITAL_WALLET"]
        ),
        "sales_channel": random.choice(["STORE", "ONLINE"]),
        "transaction_status": random.choice(
            ["COMPLETED", "CANCELLED", "PENDING"]
        ),
        "currency": "PEN",
    }


def write_batch(batch_number: int, records: list[dict]):
    batch_dir = OUTPUT_DIR / f"batch_{batch_number}"
    batch_dir.mkdir(parents=True, exist_ok=True)

    for file_number in range(1, 3):
        start = (file_number - 1) * 50
        file_records = records[start:start + 50]

        file_path = batch_dir / (
            f"Sales_Batch_{batch_number}_{file_number}.csv"
        )

        with file_path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(file_records)

        print(f"Created: {file_path} ({len(file_records)} records)")


def main():
    customers = load_ids(CUSTOMERS_FILE, "customer_id")
    products = load_ids(PRODUCTS_FILE, "product_id")
    stores = load_ids(STORES_FILE, "store_id")

    all_records = [
        generate_record(i, customers, products, stores)
        for i in range(1, 286)
    ]

    batch_1 = all_records[:100]

    # Five exact duplicates from Batch 1.
    batch_2 = all_records[100:195] + batch_1[:5]

    # Ten exact duplicates from previous batches.
    batch_3 = all_records[195:285] + batch_1[5:10] + batch_2[:5]

    random.shuffle(batch_2)
    random.shuffle(batch_3)

    write_batch(1, batch_1)
    write_batch(2, batch_2)
    write_batch(3, batch_3)

    print("\nGeneration completed.")
    print(f"Total physical records: {len(batch_1) + len(batch_2) + len(batch_3)}")
    print("Expected unique records: 285")
    print("Expected duplicate records: 15")


if __name__ == "__main__":
    main()
