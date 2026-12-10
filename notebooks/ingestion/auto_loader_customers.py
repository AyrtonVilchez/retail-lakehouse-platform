
# Databricks notebook source

# COMMAND ----------
# 1. Imports and configuration

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    BooleanType,
    TimestampType
)
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/retail/bronze/raw/incoming/customers/"
SCHEMA_LOCATION = "/Volumes/retail/bronze/raw/_schemas/customers/"
CHECKPOINT_LOCATION = "/Volumes/retail/bronze/raw/_checkpoints/customers/"

TARGET_TABLE = "retail.bronze.customers"


# COMMAND ----------
# 2. Define the explicit schema

customers_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("birth_date", DateType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("country", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("customer_segment", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("updated_at", TimestampType(), True)
])

print("Customer schema defined successfully.")


# COMMAND ----------
# 3. Configure Auto Loader

customers_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    .option("header", "true")
    .schema(customers_schema)
    .load(SOURCE_PATH)
)

customers_stream.printSchema()


# COMMAND ----------
# 4. Incremental ingestion into Bronze

ingestion_query = (
    customers_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

ingestion_query.awaitTermination()

print("Auto Loader ingestion completed successfully.")


# COMMAND ----------
# 5. Validate ingestion results

customers_bronze = spark.table(TARGET_TABLE)

total_records = customers_bronze.count()

incremental_customers = customers_bronze.filter(
    F.col("customer_id").between("CUST010001", "CUST010100")
)

incremental_count = incremental_customers.count()

unique_ids = customers_bronze.select(
    "customer_id"
).distinct().count()

print(f"Total customers: {total_records}")
print(f"Incremental customers: {incremental_count}")
print(f"Unique customer IDs: {unique_ids}")

display(
    incremental_customers.orderBy("customer_id")
)


# COMMAND ----------
# 6. Validate idempotency

# Re-execute the same stream using the existing checkpoint.
# Previously processed files should not be ingested again.

idempotency_query = (
    customers_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

idempotency_query.awaitTermination()

final_count = spark.table(TARGET_TABLE).count()

print(f"Final customer count: {final_count}")

assert final_count == total_records, (
    "Idempotency validation failed: record count changed."
)

print("Idempotency validation passed.")
