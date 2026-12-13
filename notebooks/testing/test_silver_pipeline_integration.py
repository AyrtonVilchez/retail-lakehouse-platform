
# Databricks notebook source

# COMMAND ----------

# Silver Pipeline Integration Tests
# Read-only validation of existing Silver pipeline outputs.

from pyspark.sql import functions as F

CATALOG = "retail"
SILVER_SCHEMA = "silver"

EXPECTED_TABLES = [
    "sales_silver",
    "sales_silver_enriched",
    "sales_quarantine",
    "sales_advanced_quarantine",
    "sales_quality_metrics",
]

print("Silver pipeline integration testing initialized.")

# COMMAND ----------

# Discover available tables and views.

available_objects = {
    row.tableName
    for row in spark.sql(
        f"SHOW TABLES IN {CATALOG}.{SILVER_SCHEMA}"
    ).collect()
}

discovery_results = []

for table_name in EXPECTED_TABLES:
    exists = table_name in available_objects

    discovery_results.append({
        "object_name": table_name,
        "exists": exists
    })

discovery_df = spark.createDataFrame(discovery_results)

display(discovery_df)

missing_objects = [
    item["object_name"]
    for item in discovery_results
    if not item["exists"]
]

print(f"Expected objects: {len(EXPECTED_TABLES)}")
print(f"Available objects: {len(EXPECTED_TABLES) - len(missing_objects)}")
print(f"Missing objects: {missing_objects}")



# COMMAND ----------

# Load existing Silver pipeline outputs (read-only).

silver_tables = {}

for table_name in EXPECTED_TABLES:
    full_name = f"{CATALOG}.{SILVER_SCHEMA}.{table_name}"
    df = spark.read.table(full_name)

    silver_tables[table_name] = df

    print(f"\nTable: {full_name}")
    print(f"Columns: {len(df.columns)}")
    print(f"Records: {df.count()}")
    print(f"Schema:")
    df.printSchema()

print("\nAll Silver objects were successfully loaded.")


# COMMAND ----------

# Validate quality metrics and advanced quality flags.

metrics_df = silver_tables["sales_quality_metrics"]
enriched_df = silver_tables["sales_silver_enriched"]

print("QUALITY METRICS")
display(metrics_df)

print("ADVANCED QUALITY FLAGS")
display(
    enriched_df
    .groupBy("valid_advanced_quality")
    .count()
)

print("INDIVIDUAL VALIDATION FLAGS")
validation_columns = [
    "valid_customer_reference",
    "valid_product_reference",
    "valid_store_reference",
    "valid_discount_amount",
    "valid_total_amount",
]

flag_results = []

for column_name in validation_columns:
    result = (
        enriched_df
        .groupBy(column_name)
        .count()
        .collect()
    )

    for row in result:
        flag_results.append({
            "validation": column_name,
            "result": str(row[column_name]),
            "records": row["count"],
        })

display(spark.createDataFrame(flag_results))


# COMMAND ----------

# Validate cross-view data consistency (read-only).

silver_df = silver_tables["sales_silver"]
enriched_df = silver_tables["sales_silver_enriched"]
basic_quarantine_df = silver_tables["sales_quarantine"]
advanced_quarantine_df = silver_tables["sales_advanced_quarantine"]
metrics_df = silver_tables["sales_quality_metrics"]

# Record counts
silver_count = silver_df.count()
enriched_count = enriched_df.count()
basic_quarantine_count = basic_quarantine_df.count()
advanced_quarantine_count = advanced_quarantine_df.count()

# Duplicate transaction IDs
duplicate_ids = (
    enriched_df
    .groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

# Null transaction IDs
null_ids = enriched_df.filter(
    F.col("transaction_id").isNull()
).count()

# Compare transaction IDs between Silver and enriched
silver_ids = silver_df.select("transaction_id").distinct()
enriched_ids = enriched_df.select("transaction_id").distinct()

missing_from_enriched = silver_ids.join(
    enriched_ids,
    on="transaction_id",
    how="left_anti"
).count()

missing_from_silver = enriched_ids.join(
    silver_ids,
    on="transaction_id",
    how="left_anti"
).count()

# Read pipeline metrics
metrics = metrics_df.first().asDict()

# Assertions
assert duplicate_ids == 0, "Duplicate transaction IDs found."
assert null_ids == 0, "Null transaction IDs found."
assert missing_from_enriched == 0, "Records missing from enriched output."
assert missing_from_silver == 0, "Records missing from Silver output."

assert silver_count == enriched_count, "Silver and enriched counts differ."

assert (
    metrics["total_records"]
    == metrics["valid_records"] + metrics["rejected_records"]
), "Quality metrics are inconsistent."

assert metrics["total_records"] == enriched_count
assert metrics["valid_records"] == enriched_count
assert metrics["rejected_records"] == advanced_quarantine_count

integration_results = [
    ("Silver records", silver_count),
    ("Enriched records", enriched_count),
    ("Basic quarantine records", basic_quarantine_count),
    ("Advanced quarantine records", advanced_quarantine_count),
    ("Duplicate transaction IDs", duplicate_ids),
    ("Null transaction IDs", null_ids),
    ("Missing from enriched", missing_from_enriched),
    ("Missing from Silver", missing_from_silver),
    ("Metrics total records", metrics["total_records"]),
    ("Metrics valid records", metrics["valid_records"]),
    ("Metrics rejected records", metrics["rejected_records"]),
]

display(
    spark.createDataFrame(
        integration_results,
        ["validation", "result"]
    )
)

print("CROSS-VIEW DATA CONSISTENCY TESTS: PASSED")


# COMMAND ----------

# Validate dimensional integrity in Silver Enriched.

dimension_checks = {
    "customer_registration_date": "valid_customer_reference",
    "product_created_at": "valid_product_reference",
    "store_opening_date": "valid_store_reference",
}

dimension_results = []

for dimension_column, validation_column in dimension_checks.items():

    null_count = enriched_df.filter(
        F.col(dimension_column).isNull()
    ).count()

    invalid_count = enriched_df.filter(
        ~F.coalesce(F.col(validation_column), F.lit(False))
    ).count()

    dimension_results.append({
        "dimension_attribute": dimension_column,
        "null_records": null_count,
        "invalid_references": invalid_count,
    })

dimension_results_df = spark.createDataFrame(dimension_results)

display(dimension_results_df)

# Assertions
for result in dimension_results:
    assert result["null_records"] == 0, (
        f"Null values found in {result['dimension_attribute']}"
    )
    assert result["invalid_references"] == 0, (
        f"Invalid references found in {result['dimension_attribute']}"
    )

print("DIMENSIONAL INTEGRITY TESTS: PASSED")

