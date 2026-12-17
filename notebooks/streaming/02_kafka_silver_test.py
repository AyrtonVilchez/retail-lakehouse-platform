
# Databricks notebook source

# COMMAND ----------

from src.pipelines.silver.kafka_sales_silver import (
    SOURCE_TABLE,
    parse_kafka_sales_events,
    split_valid_and_invalid_events,
)

# COMMAND ----------

# Read raw Kafka events from Bronze
bronze_df = spark.read.table(SOURCE_TABLE)

print(f"Bronze records: {bronze_df.count()}")

# COMMAND ----------

# Parse JSON events into structured columns
parsed_df = parse_kafka_sales_events(bronze_df)

display(parsed_df)

# COMMAND ----------

# Separate valid and invalid events
valid_df, quarantine_df = split_valid_and_invalid_events(
    parsed_df
)

print(f"Valid events: {valid_df.count()}")
print(f"Quarantined events: {quarantine_df.count()}")

# COMMAND ----------

display(valid_df)

# COMMAND ----------

display(quarantine_df)
