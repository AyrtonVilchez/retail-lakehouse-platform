
import csv
from pathlib import Path
from collections import Counter

base = Path("data/samples/sales_batches")
files = sorted(base.glob("batch_*/*.csv"))

all_records = []

for file in files:
    with file.open(encoding="utf-8", newline="") as f:
        records = list(csv.DictReader(f))

    print(f"{file.name}: {len(records)} records")
    all_records.extend(records)

counts = Counter(r["transaction_id"] for r in all_records)

print("\n--- VALIDATION SUMMARY ---")
print("Files:", len(files))
print("Total records:", len(all_records))
print("Unique transaction IDs:", len(counts))
print("Duplicate records:", sum(v - 1 for v in counts.values()))
print("Empty values:", sum(
    1 for r in all_records for value in r.values() if not value
))
print("Expected columns:", len(all_records[0]) if all_records else 0)
