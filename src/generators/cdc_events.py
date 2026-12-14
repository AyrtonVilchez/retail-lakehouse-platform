
from __future__ import annotations

import csv
from pathlib import Path


CDC_EVENTS = [
    {
        "customer_id": "CUST001",
        "customer_name": "Carlos Ramirez",
        "email": "carlos.ramirez@example.com",
        "city": "Lima",
        "customer_segment": "REGULAR",
        "operation": "INSERT",
        "sequence_num": 1,
    },
    {
        "customer_id": "CUST002",
        "customer_name": "Maria Torres",
        "email": "maria.torres@example.com",
        "city": "Arequipa",
        "customer_segment": "PREMIUM",
        "operation": "INSERT",
        "sequence_num": 2,
    },
    {
        "customer_id": "CUST001",
        "customer_name": "Carlos Ramirez",
        "email": "carlos.ramirez@example.com",
        "city": "Lima",
        "customer_segment": "VIP",
        "operation": "UPDATE",
        "sequence_num": 3,
    },
    {
        "customer_id": "CUST002",
        "customer_name": "Maria Torres",
        "email": "maria.torres@example.com",
        "city": "Arequipa",
        "customer_segment": "PREMIUM",
        "operation": "DELETE",
        "sequence_num": 4,
    },
    {
        "customer_id": "CUST003",
        "customer_name": "Jose Fernandez",
        "email": "jose.fernandez@example.com",
        "city": "Cusco",
        "customer_segment": "REGULAR",
        "operation": "INSERT",
        "sequence_num": 5,
    },
    {
        "customer_id": "CUST003",
        "customer_name": "Jose Fernandez",
        "email": "jose.fernandez@example.com",
        "city": "Cusco",
        "customer_segment": "PREMIUM",
        "operation": "UPDATE",
        "sequence_num": 6,
    },
]

FIELDNAMES = [
    "customer_id",
    "customer_name",
    "email",
    "city",
    "customer_segment",
    "operation",
    "sequence_num",
]


def generate_cdc_events(
    output_dir: str | Path = "data/samples/cdc_events",
) -> Path:
    """Generate deterministic synthetic customer CDC events."""

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / "customers_cdc_events.csv"

    with file_path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(CDC_EVENTS)

    return file_path


if __name__ == "__main__":
    generated_file = generate_cdc_events()
    print(f"CDC events generated: {generated_file}")
    print(f"Total events: {len(CDC_EVENTS)}")
