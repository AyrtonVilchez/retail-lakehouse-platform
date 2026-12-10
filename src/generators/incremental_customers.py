
import csv
import random
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from faker import Faker

# Reproducibility
random.seed(42)
fake = Faker("es")
Faker.seed(42)

# Project paths
project_root = Path(__file__).resolve().parents[2]
input_file = project_root / "data" / "samples" / "Customers.csv"
output_file = project_root / "data" / "samples" / "Incremental_Customers.csv"

# Read historical customers
with input_file.open("r", encoding="utf-8", newline="") as file:
    reader = csv.DictReader(file)
    fieldnames = reader.fieldnames
    historical_customers = list(reader)

if not historical_customers:
    raise ValueError("The historical Customers.csv file is empty.")

# Determine the next customer ID from the existing ID pattern
customer_ids = [row["customer_id"] for row in historical_customers]
id_pattern = re.compile(r"^(.*?)(\d+)$")

parsed_ids = [id_pattern.match(customer_id) for customer_id in customer_ids]

if any(match is None for match in parsed_ids):
    raise ValueError("Customer IDs must end with a numeric sequence.")

prefix = parsed_ids[0].group(1)
id_width = len(parsed_ids[0].group(2))

if any(match.group(1) != prefix for match in parsed_ids):
    raise ValueError("Historical customer IDs have inconsistent prefixes.")

next_id = max(int(match.group(2)) for match in parsed_ids) + 1

# Reuse existing categorical values
genders = sorted({row["gender"] for row in historical_customers})
segments = sorted({row["customer_segment"] for row in historical_customers})
cities = sorted({row["city"] for row in historical_customers})
states = sorted({row["state"] for row in historical_customers})

existing_emails = {
    row["email"].strip().lower()
    for row in historical_customers
}

# Generate 100 new customers
new_customers = []

registration_start = date(2026, 12, 9)
registration_end = date(2026, 12, 10)

for i in range(100):
    first_name = fake.first_name()
    last_name = fake.last_name()

    email = fake.unique.email().lower()
    while email in existing_emails:
        email = fake.unique.email().lower()

    existing_emails.add(email)

    birth_date = fake.date_between(
        start_date="-75y",
        end_date="-18y"
    )

    registration_date = fake.date_between(
        start_date=registration_start,
        end_date=registration_end
    )

    customer = {
        "customer_id": f"{prefix}{next_id + i:0{id_width}d}",
        "first_name": first_name,
        "last_name": last_name,
        "email": email,
        "phone": fake.phone_number(),
        "gender": random.choice(genders),
        "birth_date": birth_date.isoformat(),
        "city": random.choice(cities),
        "state": random.choice(states),
        "country": "Peru",
        "registration_date": registration_date.isoformat(),
        "customer_segment": random.choice(segments),
        "is_active": "True",
        "updated_at": datetime.now(timezone.utc).replace(
            tzinfo=None
        ).isoformat(sep=" ", timespec="seconds")
    }

    new_customers.append(customer)

# Write incremental CSV
with output_file.open("w", encoding="utf-8", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(new_customers)

print(f"Generated customers: {len(new_customers)}")
print(f"First customer ID: {new_customers[0]['customer_id']}")
print(f"Last customer ID: {new_customers[-1]['customer_id']}")
print(f"Output file: {output_file}")
