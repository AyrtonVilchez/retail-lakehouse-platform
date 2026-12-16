# Databricks notebook source

# COMMAND ----------

# Import the Kafka consumer functions

from src.streaming.kafka_consumer import (
    read_sales_stream,
    decode_sales_stream,
    write_sales_stream,
)

# COMMAND ----------

# Initialize the Kafka stream

kafka_stream = read_sales_stream(
    spark=spark,
    dbutils=dbutils,
)

# COMMAND ----------

# Decode Kafka messages

sales_stream = decode_sales_stream(kafka_stream)

# COMMAND ----------

# Display the incoming Kafka events

# COMMAND ----------

# Start the Kafka-to-Delta streaming query

query = write_sales_stream(sales_stream)

print(f"Streaming query active: {query.isActive}")