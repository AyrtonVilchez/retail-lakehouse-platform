"""
Kafka consumer using Databricks Structured Streaming.

Reads sales events from Confluent Cloud.
"""

# Kafka connection configuration
KAFKA_BOOTSTRAP_SERVERS = (
    "lkc-6k17jv6.us-east-2.aws.public.confluent.cloud:9092"
)

KAFKA_TOPIC = "retail-sales"

KAFKA_SECRET_SCOPE = "retail-kafka-secrets"

KAFKA_API_KEY_SECRET = "kafka-api-key"

KAFKA_API_SECRET_SECRET = "kafka-api-secret"

BRONZE_TABLE = "retail.bronze.sales_kafka_raw"

CHECKPOINT_LOCATION = (
    "/Volumes/retail/bronze/raw/checkpoints/sales_kafka"
)

def get_kafka_stream_options(dbutils):
    """
    Build Kafka connection options using Databricks Secrets.
    """

    api_key = dbutils.secrets.get(
        scope=KAFKA_SECRET_SCOPE,
        key=KAFKA_API_KEY_SECRET,
    )

    api_secret = dbutils.secrets.get(
        scope=KAFKA_SECRET_SCOPE,
        key=KAFKA_API_SECRET_SECRET,
    )

    jaas_config = (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{api_key}" '
        f'password="{api_secret}";'
    )

    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "subscribe": KAFKA_TOPIC,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas_config,
        "startingOffsets": "earliest",
        "failOnDataLoss": "false",
    }

def read_sales_stream(spark, dbutils):
    """
    Read sales events from Confluent Cloud using Spark Structured Streaming.
    """

    kafka_options = get_kafka_stream_options(dbutils)

    return (
        spark.readStream
        .format("kafka")
        .options(**kafka_options)
        .load()
    )

def decode_sales_stream(kafka_stream):
    """
    Decode Kafka messages and preserve Kafka metadata.
    """
    from pyspark.sql.functions import col

    return kafka_stream.select(
        col("key").cast("string").alias("event_key"),
        col("value").cast("string").alias("event_json"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

def write_sales_stream(sales_stream):
    """
    Persist Kafka sales events into the Bronze Delta table.
    """

    return (
        sales_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            CHECKPOINT_LOCATION,
        )
        .trigger(availableNow=True)
        .toTable(BRONZE_TABLE)
    )

