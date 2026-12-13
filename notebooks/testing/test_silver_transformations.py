
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    TimestampType,
    IntegerType,
    DecimalType,
)

from datetime import date, datetime
from decimal import Decimal

from src.pipelines.silver.transformations import (
    get_sales_with_dimensions,
)

print("Silver transformation testing initialized.")


# COMMAND ----------

# Define test schemas

sales_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("transaction_date", DateType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("store_id", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("unit_price", DecimalType(12, 2), False),
    StructField("discount_percent", DecimalType(5, 2), False),
    StructField("discount_amount", DecimalType(12, 2), False),
    StructField("total_amount", DecimalType(12, 2), False),
])

customers_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("registration_date", DateType(), False),
    StructField("customer_segment", StringType(), True),
])

products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("created_at", TimestampType(), False),
    StructField("category", StringType(), True),
])

stores_schema = StructType([
    StructField("store_id", StringType(), False),
    StructField("opening_date", DateType(), False),
    StructField("store_type", StringType(), True),
])

print("Test schemas created successfully.")



# COMMAND ----------

# Create synthetic sales records

sales_data = [
    # Valid transaction
    ("TX001", date(2026, 1, 15), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Invalid customer reference
    ("TX002", date(2026, 1, 15), "C999", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Invalid product reference
    ("TX003", date(2026, 1, 15), "C001", "P999", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Invalid store reference
    ("TX004", date(2026, 1, 15), "C001", "P001", "S999",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Invalid discount amount
    ("TX005", date(2026, 1, 15), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("15.00"), Decimal("185.00")),

    # Invalid total amount
    ("TX006", date(2026, 1, 15), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("190.00")),
]

customers_data = [
    ("C001", date(2025, 1, 1), "REGULAR"),
]

products_data = [
    ("P001", datetime(2025, 1, 1, 0, 0, 0), "ELECTRONICS"),
]

stores_data = [
    ("S001", date(2025, 1, 1), "PHYSICAL"),
]

# Create DataFrames

sales_test_df = spark.createDataFrame(sales_data, schema=sales_schema)
customers_test_df = spark.createDataFrame(customers_data, schema=customers_schema)
products_test_df = spark.createDataFrame(products_data, schema=products_schema)
stores_test_df = spark.createDataFrame(stores_data, schema=stores_schema)

print("Synthetic test data created successfully.")

print(f"Sales: {sales_test_df.count()}")
print(f"Customers: {customers_test_df.count()}")
print(f"Products: {products_test_df.count()}")
print(f"Stores: {stores_test_df.count()}")

display(sales_test_df)


# COMMAND ----------

# Apply advanced Silver transformations

transformed_df = get_sales_with_dimensions(
    sales_df=sales_test_df,
    customers_df=customers_test_df,
    products_df=products_test_df,
    stores_df=stores_test_df
)

print("Advanced transformations executed successfully.")

display(
    transformed_df.select(
        "transaction_id",
        "valid_customer_reference",
        "valid_product_reference",
        "valid_store_reference",
        "valid_discount_amount",
        "valid_total_amount",
        "valid_advanced_quality"
    ).orderBy("transaction_id")
)



# COMMAND ----------

# Automated assertions for advanced transformations

results = {
    row["transaction_id"]: row
    for row in transformed_df.collect()
}

# 1. Validate total records
assert len(results) == 6, "Expected 6 transformed records"

# 2. Validate valid transaction
assert results["TX001"]["valid_advanced_quality"] is True

# 3. Validate customer reference
assert results["TX002"]["valid_customer_reference"] is False

# 4. Validate product reference
assert results["TX003"]["valid_product_reference"] is False

# 5. Validate store reference
assert results["TX004"]["valid_store_reference"] is False

# 6. Validate discount calculation
assert results["TX005"]["valid_discount_amount"] is False

# 7. Validate total amount calculation
assert results["TX006"]["valid_total_amount"] is False

# 8. Validate rejected records
valid_count = transformed_df.filter(
    F.col("valid_advanced_quality")
).count()

rejected_count = transformed_df.filter(
    ~F.coalesce(
        F.col("valid_advanced_quality"),
        F.lit(False)
    )
).count()

assert valid_count == 1
assert rejected_count == 5

print("======================================")
print("ADVANCED TRANSFORMATION TESTS: PASSED")
print("======================================")
print(f"Total records: {len(results)}")
print(f"Valid records: {valid_count}")
print(f"Rejected records: {rejected_count}")
print("All assertions passed.")


# COMMAND ----------

# Test transactions before dimension dates

date_test_sales = [
    # Transaction before customer registration
    ("TX_DATE_001", date(2024, 6, 1), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Transaction before product creation
    ("TX_DATE_002", date(2024, 6, 1), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Transaction before store opening
    ("TX_DATE_003", date(2024, 6, 1), "C001", "P001", "S001",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),
]

date_test_sales_df = spark.createDataFrame(
    date_test_sales,
    schema=sales_schema
)

# Create dimension DataFrames with different effective dates

date_test_customers_df = spark.createDataFrame(
    [("C001", date(2025, 1, 1), "REGULAR")],
    schema=customers_schema
)

date_test_products_df = spark.createDataFrame(
    [("P001", datetime(2025, 1, 1, 0, 0, 0), "ELECTRONICS")],
    schema=products_schema
)

date_test_stores_df = spark.createDataFrame(
    [("S001", date(2025, 1, 1), "PHYSICAL")],
    schema=stores_schema
)

# Execute transformations

date_transformed_df = get_sales_with_dimensions(
    sales_df=date_test_sales_df,
    customers_df=date_test_customers_df,
    products_df=date_test_products_df,
    stores_df=date_test_stores_df
)

display(
    date_transformed_df.select(
        "transaction_id",
        "valid_customer_reference",
        "valid_product_reference",
        "valid_store_reference",
        "valid_advanced_quality"
    )
)


# COMMAND ----------

# Isolated temporal validation tests

isolated_sales_data = [
    # Only customer registration date is invalid
    ("TX_ISO_001", date(2024, 6, 1), "C101", "P101", "S101",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Only product creation date is invalid
    ("TX_ISO_002", date(2024, 6, 1), "C102", "P102", "S102",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),

    # Only store opening date is invalid
    ("TX_ISO_003", date(2024, 6, 1), "C103", "P103", "S103",
     2, Decimal("100.00"), Decimal("10.00"),
     Decimal("20.00"), Decimal("180.00")),
]

isolated_sales_df = spark.createDataFrame(
    isolated_sales_data,
    schema=sales_schema
)

isolated_customers_df = spark.createDataFrame([
    ("C101", date(2025, 1, 1), "REGULAR"),
    ("C102", date(2020, 1, 1), "REGULAR"),
    ("C103", date(2020, 1, 1), "REGULAR"),
], schema=customers_schema)

isolated_products_df = spark.createDataFrame([
    ("P101", datetime(2020, 1, 1), "ELECTRONICS"),
    ("P102", datetime(2025, 1, 1), "ELECTRONICS"),
    ("P103", datetime(2020, 1, 1), "ELECTRONICS"),
], schema=products_schema)

isolated_stores_df = spark.createDataFrame([
    ("S101", date(2020, 1, 1), "PHYSICAL"),
    ("S102", date(2020, 1, 1), "PHYSICAL"),
    ("S103", date(2025, 1, 1), "PHYSICAL"),
], schema=stores_schema)

isolated_results_df = get_sales_with_dimensions(
    sales_df=isolated_sales_df,
    customers_df=isolated_customers_df,
    products_df=isolated_products_df,
    stores_df=isolated_stores_df
)

display(
    isolated_results_df.select(
        "transaction_id",
        "valid_customer_reference",
        "valid_product_reference",
        "valid_store_reference",
        "valid_discount_amount",
        "valid_total_amount",
        "valid_advanced_quality"
    ).orderBy("transaction_id")
)


# COMMAND ----------

# Automated temporal validation assertions

isolated_results = {
    row["transaction_id"]: row
    for row in isolated_results_df.collect()
}

# Customer registration validation
assert isolated_results["TX_ISO_001"]["valid_customer_reference"] is False
assert isolated_results["TX_ISO_001"]["valid_product_reference"] is True
assert isolated_results["TX_ISO_001"]["valid_store_reference"] is True

# Product creation validation
assert isolated_results["TX_ISO_002"]["valid_customer_reference"] is True
assert isolated_results["TX_ISO_002"]["valid_product_reference"] is False
assert isolated_results["TX_ISO_002"]["valid_store_reference"] is True

# Store opening validation
assert isolated_results["TX_ISO_003"]["valid_customer_reference"] is True
assert isolated_results["TX_ISO_003"]["valid_product_reference"] is True
assert isolated_results["TX_ISO_003"]["valid_store_reference"] is False

# All three transactions must be rejected
assert all(
    row["valid_advanced_quality"] is False
    for row in isolated_results.values()
)

print("======================================")
print("TEMPORAL VALIDATION TESTS: PASSED")
print("======================================")
print("Customer registration: PASSED")
print("Product creation: PASSED")
print("Store opening: PASSED")
print("All assertions passed.")


# COMMAND ----------

# Calculate advanced data quality metrics

metrics_df = transformed_df.agg(
    F.count("*").alias("total_records"),

    F.sum(
        F.when(F.col("valid_advanced_quality"), 1).otherwise(0)
    ).alias("valid_records"),

    F.sum(
        F.when(
            ~F.coalesce(
                F.col("valid_advanced_quality"),
                F.lit(False)
            ),
            1
        ).otherwise(0)
    ).alias("rejected_records"),

    F.sum(
        F.when(
            ~F.col("valid_customer_reference"), 1
        ).otherwise(0)
    ).alias("invalid_customer_reference"),

    F.sum(
        F.when(
            ~F.col("valid_product_reference"), 1
        ).otherwise(0)
    ).alias("invalid_product_reference"),

    F.sum(
        F.when(
            ~F.col("valid_store_reference"), 1
        ).otherwise(0)
    ).alias("invalid_store_reference"),

    F.sum(
        F.when(
            ~F.coalesce(
                F.col("valid_discount_amount"),
                F.lit(False)
            ),
            1
        ).otherwise(0)
    ).alias("invalid_discount_amount"),

    F.sum(
        F.when(
            ~F.coalesce(
                F.col("valid_total_amount"),
                F.lit(False)
            ),
            1
        ).otherwise(0)
    ).alias("invalid_total_amount")
)

display(metrics_df)


# COMMAND ----------

# Automated quality metrics assertions

metrics = metrics_df.first().asDict()

expected_metrics = {
    "total_records": 6,
    "valid_records": 1,
    "rejected_records": 5,
    "invalid_customer_reference": 1,
    "invalid_product_reference": 1,
    "invalid_store_reference": 1,
    "invalid_discount_amount": 1,
    "invalid_total_amount": 1,
}

for metric_name, expected_value in expected_metrics.items():

    actual_value = metrics[metric_name]

    assert actual_value == expected_value, (
        f"{metric_name}: expected {expected_value}, got {actual_value}"
    )

# Validate record consistency
assert (
    metrics["valid_records"] + metrics["rejected_records"]
    == metrics["total_records"]
)

print("======================================")
print("QUALITY METRICS TESTS: PASSED")
print("======================================")

for metric_name, actual_value in metrics.items():
    print(f"{metric_name}: {actual_value}")

print("All assertions passed.")


# COMMAND ----------

# Simulate Silver enriched and advanced quarantine outputs

valid_condition = F.coalesce(
    F.col("valid_advanced_quality"),
    F.lit(False)
)

silver_test_df = (
    transformed_df
    .filter(valid_condition)
    .withColumn("payment_method", F.upper(F.trim(F.lit(" card "))))
    .withColumn("sales_channel", F.upper(F.trim(F.lit(" online "))))
    .withColumn("transaction_status", F.upper(F.trim(F.lit(" completed "))))
    .withColumn("currency", F.upper(F.trim(F.lit(" pen "))))
)

quarantine_test_df = transformed_df.filter(~valid_condition)

# Display results

print(f"Silver records: {silver_test_df.count()}")
print(f"Quarantine records: {quarantine_test_df.count()}")

display(
    silver_test_df.select(
        "transaction_id",
        "valid_advanced_quality",
        "payment_method",
        "sales_channel",
        "transaction_status",
        "currency"
    )
)

display(
    quarantine_test_df.select(
        "transaction_id",
        "valid_advanced_quality"
    ).orderBy("transaction_id")
)


# COMMAND ----------

# Automated Silver and Quarantine assertions

silver_count = silver_test_df.count()
quarantine_count = quarantine_test_df.count()

assert silver_count == 1, (
    f"Expected 1 Silver record, got {silver_count}"
)

assert quarantine_count == 5, (
    f"Expected 5 quarantine records, got {quarantine_count}"
)

assert (
    silver_count + quarantine_count == transformed_df.count()
)

# Validate normalized values
silver_record = silver_test_df.first()

assert silver_record["payment_method"] == "CARD"
assert silver_record["sales_channel"] == "ONLINE"
assert silver_record["transaction_status"] == "COMPLETED"
assert silver_record["currency"] == "PEN"

# Validate quarantined transaction IDs
quarantined_ids = {
    row["transaction_id"]
    for row in quarantine_test_df.select("transaction_id").collect()
}

expected_quarantined_ids = {
    "TX002", "TX003", "TX004", "TX005", "TX006"
}

assert quarantined_ids == expected_quarantined_ids

print("======================================")
print("SILVER AND QUARANTINE TESTS: PASSED")
print("======================================")
print(f"Silver records: {silver_count}")
print(f"Quarantine records: {quarantine_count}")
print("Normalization: PASSED")
print("Record classification: PASSED")
print("All assertions passed.")


# COMMAND ----------

# Data consistency validation

source_ids = {
    row["transaction_id"]
    for row in transformed_df.select("transaction_id").collect()
}

silver_ids = {
    row["transaction_id"]
    for row in silver_test_df.select("transaction_id").collect()
}

quarantine_ids = {
    row["transaction_id"]
    for row in quarantine_test_df.select("transaction_id").collect()
}

# No records should be lost
assert source_ids == silver_ids.union(quarantine_ids)

# No records should appear in both outputs
assert silver_ids.isdisjoint(quarantine_ids)

# No duplicate transaction IDs
assert len(source_ids) == transformed_df.count()
assert len(silver_ids) == silver_test_df.count()
assert len(quarantine_ids) == quarantine_test_df.count()

print("======================================")
print("DATA CONSISTENCY TESTS: PASSED")
print("======================================")
print(f"Source records: {len(source_ids)}")
print(f"Silver records: {len(silver_ids)}")
print(f"Quarantine records: {len(quarantine_ids)}")
print("No records lost: PASSED")
print("No overlapping records: PASSED")
print("No duplicate transaction IDs: PASSED")

