# Databricks notebook source
# MAGIC %md
# MAGIC # Auto Loader Sales advanced
# MAGIC
# MAGIC This notebook demonstrates:
# MAGIC - Multi-file ingestion.
# MAGIC - Incremental batches.
# MAGIC - Deduplication.
# MAGIC - Monitoring.

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType,
    DateType, IntegerType, DecimalType
)

sales_schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("transaction_date", DateType()),
    StructField("transaction_time", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("store_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DecimalType(12, 2)),
    StructField("discount_percent", DecimalType(5, 2)),
    StructField("discount_amount", DecimalType(12, 2)),
    StructField("total_amount", DecimalType(14, 2)),
    StructField("payment_method", StringType()),
    StructField("sales_channel", StringType()),
    StructField("transaction_status", StringType()),
    StructField("currency", StringType())
])

source_path = "/Volumes/retail/bronze/raw/incoming/sales_advanced/batch_1/"

schema_location = "/Volumes/retail/bronze/raw/_schemas/sales_advanced/batch_1/"

checkpoint_location = "/Volumes/retail/bronze/raw/_checkpoints/sales_advanced/batch_1/"

target_table = "retail.bronze.sales_advanced"

print("Schema and paths configured successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Batch 1 ingestion
# MAGIC
# MAGIC Upload Sales_Batch_1_1.csv and Sales_Batch_1_2.csv to the incremental source directory
# MAGIC 

# COMMAND ----------

sales_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "none")
    .option("header", "true")
    .schema(sales_schema)
    .load(source_path)
)

print("Auto Loader stream configured successfully.")

query = (
    sales_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location)
    .trigger(availableNow=True)
    .toTable(target_table)
)

print("Batch 1 ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Batch 2 ingestion
# MAGIC
# MAGIC Upload Sales_Batch_2_1.csv and Sales_Batch_2_2.csv to the incremental source directory
# MAGIC 5 duplicated records
# MAGIC 

# COMMAND ----------

source_path_batch_2 = "/Volumes/retail/bronze/raw/incoming/sales_advanced/batch_2/"

schema_location_batch_2 = "/Volumes/retail/bronze/raw/_schemas/sales_advanced/batch_2/"

checkpoint_location_batch_2 = "/Volumes/retail/bronze/raw/_checkpoints/sales_advanced/batch_2/"

sales_stream_batch_2 = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", schema_location_batch_2)
    .option("cloudFiles.schemaEvolutionMode", "none")
    .option("header", "true")
    .schema(sales_schema)
    .load(source_path_batch_2)
)

print("Batch 2 stream configured successfully.")

query_batch_2 = (
    sales_stream_batch_2.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location_batch_2)
    .trigger(availableNow=True)
    .toTable(target_table)
)

print("Batch 2 ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Batch 3 ingestion
# MAGIC
# MAGIC Upload Sales_Batch_3_1.csv and Sales_Batch_3_2.csv to the incremental source directory
# MAGIC added 10 duplicate records
# MAGIC 

# COMMAND ----------

source_path_batch_3 = "/Volumes/retail/bronze/raw/incoming/sales_advanced/batch_3/"

schema_location_batch_3 = "/Volumes/retail/bronze/raw/_schemas/sales_advanced/batch_3/"

checkpoint_location_batch_3 = "/Volumes/retail/bronze/raw/_checkpoints/sales_advanced/batch_3/"

sales_stream_batch_3 = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", schema_location_batch_3)
    .option("cloudFiles.schemaEvolutionMode", "none")
    .option("header", "true")
    .schema(sales_schema)
    .load(source_path_batch_3)
)

print("Batch 3 stream configured successfully.")

query_batch_3 = (
    sales_stream_batch_3.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location_batch_3)
    .trigger(availableNow=True)
    .toTable(target_table)
)

print("Batch 3 ingestion completed.")

# MAGIC %md
# MAGIC ## 5. Deduplication
# MAGIC
# MAGIC Create retail.silver.sales_advanced_deduplicated
# MAGIC 

from pyspark.sql import functions as F

sales_bronze = spark.table("retail.bronze.sales_advanced")

sales_deduplicated = sales_bronze.dropDuplicates(
    ["transaction_id"]
)

(
    sales_deduplicated.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retail.silver.sales_advanced_deduplicated")
)

print("Sales deduplication completed.")

# MAGIC %md
# MAGIC ## 6. Monitoring
# MAGIC
# MAGIC Check 3 STREAMING UPDATE with operation metrics
# MAGIC 

# MAGIC %sql
DESCRIBE HISTORY retail.bronze.sales_advanced;