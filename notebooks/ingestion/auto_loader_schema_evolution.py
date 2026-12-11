
# Databricks notebook source
# MAGIC %md
# MAGIC # Auto Loader - Schema Evolution and Rescued Data
# MAGIC
# MAGIC This notebook demonstrates:
# MAGIC - Schema inference and evolution.
# MAGIC - addNewColumns mode.
# MAGIC - Stream restart after schema changes.
# MAGIC - Rescued Data for incompatible values.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    BooleanType,
    TimestampType
)

# Schema Evolution paths
evolution_source = "/Volumes/retail/bronze/raw/incoming/customers_evolution/"
evolution_schema = "/Volumes/retail/bronze/raw/_schemas/customers_evolution/"
evolution_checkpoint = "/Volumes/retail/bronze/raw/_checkpoints/customers_evolution/"
evolution_table = "retail.bronze.customers_evolution"

# Rescued Data paths
rescued_source = "/Volumes/retail/bronze/raw/incoming/customers_rescued/"
rescued_schema_location = "/Volumes/retail/bronze/raw/_schemas/customers_rescued/"
rescued_checkpoint = "/Volumes/retail/bronze/raw/_checkpoints/customers_rescued/"
rescued_table = "retail.bronze.customers_rescued"

print("Notebook configuration completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Schema Evolution - V1
# MAGIC
# MAGIC Upload Customers_Evolution_V1.csv to the evolution source directory
# MAGIC before executing this section.

# COMMAND ----------

customers_v1_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", evolution_schema)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("header", "true")
    .load(evolution_source)
)

customers_v1_query = (
    customers_v1_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("mergeSchema", "true")
    .option("checkpointLocation", evolution_checkpoint)
    .trigger(availableNow=True)
    .toTable(evolution_table)
)

customers_v1_query.awaitTermination()

print("V1 ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate V1
# MAGIC
# MAGIC Expected: 5 records.

# COMMAND ----------

df_evolution = spark.table(evolution_table)

print("Total records:", df_evolution.count())
print("Columns:", len(df_evolution.columns))

display(
    df_evolution.select(
        "customer_id",
        "_rescued_data"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Schema Evolution - V2
# MAGIC
# MAGIC Upload Customers_Evolution_V2.csv to the same source directory.
# MAGIC
# MAGIC Execute the following cell. The first execution may raise
# MAGIC UnknownFieldException because Auto Loader detected loyalty_tier.
# MAGIC After the schema is updated, rerun this cell using the SAME
# MAGIC schema location and checkpoint.

# COMMAND ----------

customers_v2_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", evolution_schema)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("header", "true")
    .load(evolution_source)
)

customers_v2_query = (
    customers_v2_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("mergeSchema", "true")
    .option("checkpointLocation", evolution_checkpoint)
    .trigger(availableNow=True)
    .toTable(evolution_table)
)

customers_v2_query.awaitTermination()

print("V2 ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate Schema Evolution
# MAGIC
# MAGIC Expected:
# MAGIC - 10 records.
# MAGIC - 16 columns, including _rescued_data.
# MAGIC - loyalty_tier populated for V2 records.

# COMMAND ----------

df_evolution = spark.table(evolution_table)

print("Total records:", df_evolution.count())
print("Total columns:", len(df_evolution.columns))
print("Columns:", df_evolution.columns)

display(
    df_evolution.select(
        "customer_id",
        "loyalty_tier",
        "_rescued_data"
    )
)

# COMMAND ----------

df_evolution.select(
    F.count("*").alias("total_records"),
    F.count("_rescued_data").alias("rescued_records")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Rescued Data - Explicit Schema
# MAGIC
# MAGIC The test file contains INVALID_DATE in birth_date.
# MAGIC The expected data type is DATE.

# COMMAND ----------

customer_schema = StructType([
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

rescued_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", rescued_schema_location)
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("header", "true")
    .schema(customer_schema)
    .load(rescued_source)
)

rescued_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Rescued Data Ingestion

# COMMAND ----------

rescued_query = (
    rescued_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", rescued_checkpoint)
    .trigger(availableNow=True)
    .toTable(rescued_table)
)

rescued_query.awaitTermination()

print("Rescued Data ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validate Rescued Data
# MAGIC
# MAGIC Expected:
# MAGIC - 1 record.
# MAGIC - birth_date is NULL.
# MAGIC - _rescued_data contains INVALID_DATE.

# COMMAND ----------

df_rescued = spark.table(rescued_table)

display(
    df_rescued.select(
        "customer_id",
        "birth_date",
        "_rescued_data"
    )
)

# COMMAND ----------

df_rescued.select(
    F.count("*").alias("total_records"),
    F.count("_rescued_data").alias("rescued_records"),
    F.count(
        F.when(F.col("birth_date").isNull(), True)
    ).alias("null_birth_dates")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Final Summary

# COMMAND ----------

print("SCHEMA EVOLUTION SUMMARY")
print("------------------------")
print("Evolution records:", df_evolution.count())
print("Evolution columns:", len(df_evolution.columns))

print("\nRESCUED DATA SUMMARY")
print("--------------------")
print("Rescued records:", df_rescued.count())

df_rescued.select(
    F.count("_rescued_data").alias("rescued_records")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Conclusion
# MAGIC
# MAGIC This notebook demonstrates how Auto Loader:
# MAGIC - Detects new columns in incoming files.
# MAGIC - Evolves the schema using addNewColumns.
# MAGIC - Requires stream restart after a schema update.
# MAGIC - Preserves incompatible values in _rescued_data.
# MAGIC - Uses independent checkpoints to isolate ingestion processes.
