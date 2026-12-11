
import csv
from pathlib import Path


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_OUTPUT_DIR = PROJECT_ROOT / "data" / "samples"

SOURCE_FILE = DATA_OUTPUT_DIR / "Customers.csv"

V1_OUTPUT_FILE = DATA_OUTPUT_DIR / "Customers_Evolution_V1.csv"
V2_OUTPUT_FILE = DATA_OUTPUT_DIR / "Customers_Evolution_V2.csv"
RESCUED_OUTPUT_FILE = DATA_OUTPUT_DIR / "Customers_Rescued.csv"

DATA_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# 2. LOAD ORIGINAL CUSTOMER DATA
# ============================================================

def load_customers():
    """Load original customer records from Customers.csv."""

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(
            f"Source file not found: {SOURCE_FILE}"
        )

    with SOURCE_FILE.open(
        mode="r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        fieldnames = reader.fieldnames
        customers = list(reader)

    if not fieldnames:
        raise ValueError("The source CSV does not contain headers.")

    if len(customers) < 11:
        raise ValueError(
            "At least 11 customer records are required "
            "to generate V1, V2 and Rescued Data."
        )

    if "customer_id" not in fieldnames:
        raise ValueError("Missing required column: customer_id")

    if "birth_date" not in fieldnames:
        raise ValueError("Missing required column: birth_date")

    return fieldnames, customers


# ============================================================
# 3. CSV GENERATION HELPER
# ============================================================

def write_csv(output_file, fieldnames, records):
    """Write records to a CSV file."""

    with output_file.open(
        mode="w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            extrasaction="raise"
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"Generated file: {output_file.name}")
    print(f"Records: {len(records)}")
    print(f"Columns: {len(fieldnames)}")
    print("-" * 50)


# ============================================================
# 4. VERSION 1 - ORIGINAL SCHEMA
# ============================================================

def generate_v1(fieldnames, customers):
    """
    Generate V1 with the original 14 columns.
    """

    v1_customers = customers[:5]

    write_csv(
        V1_OUTPUT_FILE,
        fieldnames,
        v1_customers
    )


# ============================================================
# 5. VERSION 2 - SCHEMA EVOLUTION
# ============================================================

def generate_v2(fieldnames, customers):
    """
    Generate V2 with a new column: loyalty_tier.
    """

    new_fieldnames = fieldnames + ["loyalty_tier"]

    loyalty_tiers = [
        "BRONZE",
        "SILVER",
        "GOLD",
        "PLATINUM",
        "GOLD"
    ]

    v2_customers = []

    for customer, tier in zip(
        customers[5:10],
        loyalty_tiers
    ):

        new_customer = customer.copy()
        new_customer["loyalty_tier"] = tier

        v2_customers.append(new_customer)

    write_csv(
        V2_OUTPUT_FILE,
        new_fieldnames,
        v2_customers
    )


# ============================================================
# 6. RESCUED DATA - INCOMPATIBLE DATA TYPE
# ============================================================

def generate_rescued_data(fieldnames, customers):
    """
    Generate one customer with an invalid birth_date.

    The original schema expects birth_date to be a DATE.
    The value INVALID_DATE will be used to test whether
    Auto Loader captures the incompatible value in
    the rescued data column.
    """

    rescued_customer = customers[10].copy()

    rescued_customer["customer_id"] = "CUST_RESCUED_001"

    rescued_customer["birth_date"] = "INVALID_DATE"

    write_csv(
        RESCUED_OUTPUT_FILE,
        fieldnames,
        [rescued_customer]
    )

    print("Invalid field: birth_date")
    print("Expected type: DATE")
    print("Provided value: INVALID_DATE")
    print("-" * 50)


# ============================================================
# 7. MAIN EXECUTION
# ============================================================

def main():

    print("=" * 50)
    print("CUSTOMERS SCHEMA EVOLUTION DATA GENERATOR")
    print("=" * 50)

    fieldnames, customers = load_customers()

    print(f"Source records loaded: {len(customers)}")
    print(f"Original columns: {len(fieldnames)}")
    print("=" * 50)

    generate_v1(fieldnames, customers)

    generate_v2(fieldnames, customers)

    generate_rescued_data(fieldnames, customers)

    print("=" * 50)
    print("ALL FILES GENERATED SUCCESSFULLY")
    print("=" * 50)


if __name__ == "__main__":
    main()
