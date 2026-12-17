# Kafka Silver Processing

## Overview

This component implements the processing and data quality validation of retail sales events ingested from Confluent Cloud into the Bronze layer.

It transforms raw Kafka messages into structured datasets, separating valid events from rejected records before their persistence in the Silver and Quarantine layers.

## Architecture

**Data flow:**

Bronze (`retail.bronze.sales_kafka_raw`) → JSON Parsing → Schema Enforcement → Data Quality Validation → Valid Events / Quarantine Events

### Technologies

- Python
- PySpark
- Apache Spark
- Spark Structured Streaming
- Delta Lake
- Databricks
- Unity Catalog

## Source Data

The processing reads raw Kafka events from:

`retail.bronze.sales_kafka_raw`

The source table contains:

| Column | Description |
|---|---|
| `event_key` | Kafka message key |
| `event_json` | Raw event payload in JSON format |
| `topic` | Kafka topic |
| `partition` | Kafka partition |
| `offset` | Message offset |
| `kafka_timestamp` | Kafka message timestamp |

## Implementation

The processing logic is implemented in:

- `src/pipelines/silver/kafka_quality_rules.py`
- `src/pipelines/silver/kafka_sales_silver.py`

The validation notebook is:

`notebooks/streaming/02_kafka_silver_test.py`

### Event Schema

The JSON payload is parsed into a structured schema containing:

| Column | Data type | Description |
|---|---|---|
| `event_id` | String | Unique event identifier |
| `event_timestamp` | Timestamp | Business event timestamp |
| `store_id` | String | Store identifier |
| `customer_id` | String | Customer identifier |
| `product_id` | String | Product identifier |
| `quantity` | Integer | Units sold |
| `unit_price` | Double | Unit price |
| `total_amount` | Double | Total transaction amount |
| `currency` | String | Transaction currency |
| `event_key` | String | Kafka message key |
| `topic`