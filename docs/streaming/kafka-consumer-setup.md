# Kafka Consumer Setup

## Overview

This component implements the ingestion of real-time retail sales events from Confluent Cloud into the Databricks Lakehouse platform.

It uses Apache Kafka and Spark Structured Streaming to consume events from the `retail-sales` topic and persist the raw messages into the Bronze layer using Delta Lake.

## Architecture

**Data flow:**

Confluent Cloud → Kafka Topic (`retail-sales`) → Spark Structured Streaming → Delta Lake (Bronze)

### Technologies

- Confluent Cloud
- Apache Kafka
- Python
- `confluent-kafka`
- Databricks
- Spark Structured Streaming
- Delta Lake
- Unity Catalog

## Confluent Cloud Configuration

The streaming environment was configured with the following resources:

| Resource | Configuration |
|---|---|
| Environment | `retail-streaming-dev` |
| Cluster | `retail-streaming-cluster` |
| Cloud provider | AWS |
| Region | `us-east-2` |
| Cluster type | Basic |
| Topic | `retail-sales` |
| Partitions | 3 |

Kafka authentication credentials are managed through a Databricks Secret Scope rather than being hardcoded in the source code.

**Secret scope:** `retail-kafka-secrets`

## Kafka Consumer

The consumer was implemented in:

`src/streaming/kafka_consumer.py`

Its responsibilities include:

- Connecting securely to Confluent Cloud.
- Subscribing to the `retail-sales` topic.
- Reading Kafka messages using Spark Structured Streaming.
- Parsing and retaining the raw JSON event.
- Preserving Kafka metadata, including topic, partition, offset, and timestamp.
- Ingesting records into the Bronze layer.

### Bronze Target Table

`retail.bronze.sales_kafka_raw`

The ingestion preserves the following fields:

| Column | Description |
|---|---|
| `event_key` | Kafka message key |
| `event_json` | Raw event payload in JSON format |
| `topic` | Kafka topic |
| `partition` | Kafka partition |
| `offset` | Message offset |
| `kafka_timestamp` | Kafka message timestamp |

### Streaming Configuration

- Starting offsets: `earliest`
- Data loss handling: `failOnDataLoss = false`
- Trigger: `availableNow = true`
- Checkpoint location: `/Volumes/retail/bronze/raw/checkpoints/sales_kafka`

The checkpoint allows the consumer to track processed offsets and resume ingestion without reprocessing previously committed messages.

## Validation and Results

The consumer was executed in Databricks and validated through successive ingestion runs.

| Execution | New events | Total records |
|---|---:|---:|
| Initial ingestion | 10 | 10 |
| Subsequent ingestion | 3 | 13 |

After the second execution, the Bronze table contained:

- 13 total records.
- 13 distinct event IDs.
- No duplicated events.
- Kafka metadata successfully preserved.

## Security Considerations

- Kafka API credentials are stored in Databricks Secrets.
- Sensitive credentials are not included in source code.
- Local development credentials are managed through environment variables.
- Checkpoints are stored in a Unity Catalog Volume.

## Outcome

The Kafka ingestion component successfully establishes the streaming data ingestion layer for the Retail Lakehouse Platform.

It provides the foundation for downstream Silver processing, data quality validation, and Delta Lake persistence.