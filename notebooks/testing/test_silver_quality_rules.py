# Databricks notebook source

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# COMMAND ----------

from src.pipelines.silver.quality_rules import (
    QUALITY_RULES,
    VALID_RECORD_CONDITION,
)

print(f"Total quality rules: {len(QUALITY_RULES)}")
print(VALID_RECORD_CONDITION)

# ---------------------------------------------------------
# Spark session
# ---------------------------------------------------------

spark = SparkSession.builder \
    .appName("SilverQualityRulesTesting") \
    .getOrCreate()


# ---------------------------------------------------------
# Test data
# ---------------------------------------------------------

schema = """
    transaction_id STRING,
    transaction_date DATE,
    customer_id STRING,
    product_id STRING,
    store_id STRING,
    quantity INT,
    unit_price DECIMAL(12,2),
    discount_percent DECIMAL(5,2),
    total_amount DECIMAL(14,2),
    payment_method STRING,
    sales_channel STRING,
    transaction_status STRING,
    currency STRING
"""

test_data = [
    (
        "TX001", "2026-01-10", "CUST001", "PROD001", "STORE001",
        2, 100.00, 10.00, 180.00,
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        None, "2026-01-10", "CUST002", "PROD002", "STORE001",
        2, 100.00, 10.00, 180.00,
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX003", "2026-01-10", "CUST003", "PROD003", "STORE001",
        0, 100.00, 10.00, 0.00,
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX004", "2026-01-10", "CUST004", "PROD004", "STORE001",
        2, -10.00, 10.00, -18.00,
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX005", "2026-01-10", "CUST005", "PROD005", "STORE001",
        2, 100.00, 110.00, 180.00,
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX006", "2026-01-10", "CUST006", "PROD006", "STORE001",
        2, 100.00, 10.00, 180.00,
        "BITCOIN", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX007", "2026-01-10", "CUST007", "PROD007", "STORE001",
        2, 100.00, 10.00, 180.00,
        "CASH", "MOBILE", "COMPLETED", "PEN"
    ),
    (
        "TX008", "2026-01-10", "CUST008", "PROD008", "STORE001",
        2, 100.00, 10.00, 180.00,
        "CASH", "STORE", "REFUNDED", "PEN"
    ),
    (
        "TX009", "2026-01-10", "CUST009", "PROD009", "STORE001",
        2, 100.00, 10.00, 180.00,
        "CASH", "STORE", "COMPLETED", "USD"
    ),
]

test_df = spark.createDataFrame(test_data, schema=schema)


# ---------------------------------------------------------
# Evaluate quality rules
# ---------------------------------------------------------

evaluated_df = test_df.withColumn(
    "is_valid",
    F.coalesce(
        F.expr(VALID_RECORD_CONDITION),
        F.lit(False)
    )
)


# ---------------------------------------------------------
# Assertions
# ---------------------------------------------------------

valid_count = evaluated_df.filter("is_valid").count()
invalid_count = evaluated_df.filter("NOT is_valid").count()

assert len(QUALITY_RULES) == 13
assert valid_count == 1, f"Expected 1 valid record, got {valid_count}"
assert invalid_count == 8, f"Expected 8 invalid records, got {invalid_count}"

print("QUALITY RULES TESTS PASSED")
print(f"Total rules: {len(QUALITY_RULES)}")
print(f"Valid records: {valid_count}")
print(f"Invalid records: {invalid_count}")
