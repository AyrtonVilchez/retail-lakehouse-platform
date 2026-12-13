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

# COMMAND ----------

# ---------------------------------------------------------
# Spark session
# ---------------------------------------------------------

spark = SparkSession.builder \
    .appName("SilverQualityRulesTesting") \
    .getOrCreate()


# ---------------------------------------------------------
# Test data
# ---------------------------------------------------------

from datetime import date
from decimal import Decimal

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

test_date = date(2026, 1, 10)

test_data = [
    (
        "TX001", test_date, "CUST001", "PROD001", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        None, test_date, "CUST002", "PROD002", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX003", test_date, "CUST003", "PROD003", "STORE001",
        0, Decimal("100.00"), Decimal("10.00"), Decimal("0.00"),
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX004", test_date, "CUST004", "PROD004", "STORE001",
        2, Decimal("-10.00"), Decimal("10.00"), Decimal("-18.00"),
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX005", test_date, "CUST005", "PROD005", "STORE001",
        2, Decimal("100.00"), Decimal("110.00"), Decimal("180.00"),
        "CASH", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX006", test_date, "CUST006", "PROD006", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "BITCOIN", "STORE", "COMPLETED", "PEN"
    ),
    (
        "TX007", test_date, "CUST007", "PROD007", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "CASH", "MOBILE", "COMPLETED", "PEN"
    ),
    (
        "TX008", test_date, "CUST008", "PROD008", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "CASH", "STORE", "REFUNDED", "PEN"
    ),
    (
        "TX009", test_date, "CUST009", "PROD009", "STORE001",
        2, Decimal("100.00"), Decimal("10.00"), Decimal("180.00"),
        "CASH", "STORE", "COMPLETED", "USD"
    ),
]

test_df = spark.createDataFrame(test_data, schema=schema)

# COMMAND ----------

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

# COMMAND ----------

rule_results = []

for rule_name, rule_expression in QUALITY_RULES.items():

    invalid_records = test_df.filter(
        ~F.coalesce(
            F.expr(rule_expression),
            F.lit(False)
        )
    ).count()

    rule_results.append(
        (rule_name, invalid_records)
    )

rule_results_df = spark.createDataFrame(
    rule_results,
    ["quality_rule", "invalid_records"]
)

display(rule_results_df.orderBy("quality_rule"))

# COMMAND ----------

null_test_cases = [
    ("TX_NULL_DATE", "transaction_date"),
    ("TX_NULL_CUSTOMER", "customer_id"),
    ("TX_NULL_QUANTITY", "quantity"),
    ("TX_NULL_PRICE", "unit_price"),
    ("TX_NULL_DISCOUNT", "discount_percent"),
    ("TX_NULL_TOTAL", "total_amount"),
]

null_test_results = []

for transaction_id, column_name in null_test_cases:

    invalid_df = (
        test_df
        .filter(F.col("transaction_id") == "TX001")
        .withColumn("transaction_id", F.lit(transaction_id))
        .withColumn(column_name, F.lit(None).cast(test_df.schema[column_name].dataType))
    )

    evaluated = invalid_df.withColumn(
        "is_valid",
        F.coalesce(
            F.expr(VALID_RECORD_CONDITION),
            F.lit(False)
        )
    )

    is_valid = evaluated.first()["is_valid"]

    assert is_valid is False, (
        f"Null test failed for {column_name}"
    )

    null_test_results.append((column_name, "PASSED"))

print("NULL VALUE TESTS PASSED")

display(
    spark.createDataFrame(
        null_test_results,
        ["tested_column", "test_result"]
    )
)


# COMMAND ----------

# Consolidated test summary

test_summary = {
    "total_quality_rules": len(QUALITY_RULES),
    "total_test_records": test_df.count(),
    "valid_records": valid_count,
    "invalid_records": invalid_count,
    "individual_rule_tests": len(rule_results),
    "null_value_tests": len(null_test_results),
}

assert test_summary["total_quality_rules"] == 13
assert test_summary["total_test_records"] == 9
assert test_summary["valid_records"] == 1
assert test_summary["invalid_records"] == 8
assert test_summary["individual_rule_tests"] == 13
assert test_summary["null_value_tests"] == 6

print("====================================")
print("SILVER QUALITY UNIT TESTS: PASSED")
print("====================================")

for metric, value in test_summary.items():
    print(f"{metric}: {value}")