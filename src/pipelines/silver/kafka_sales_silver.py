
from pyspark.sql import DataFrame, SparkSession
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType,
)

from src.pipelines.silver.kafka_quality_rules import (
    VALID_RECORD_CONDITION,
)

SOURCE_TABLE = "retail.bronze.sales_kafka_raw"

SILVER_TABLE = "retail.silver.sales_kafka_silver"

QUARANTINE_TABLE = "retail.silver.sales_kafka_quarantine"


SALES_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("store_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
])


def parse_kafka_sales_events(bronze_df: DataFrame) -> DataFrame:
    """
    Parses Kafka JSON messages into a structured sales DataFrame.
    """

    parsed_df = bronze_df.withColumn(
        "parsed_event",
        F.from_json(
            F.col("event_json"),
            SALES_EVENT_SCHEMA,
        ),
    )

    return (
        parsed_df
        .select(
            F.col("parsed_event.*"),
            F.col("event_key"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("kafka_timestamp"),
        )
        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency"))),
        )
    )


def split_valid_and_invalid_events(
    parsed_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """
    Separates valid sales events from rejected events.
    """

    valid_condition = F.coalesce(
        F.expr(VALID_RECORD_CONDITION),
        F.lit(False),
    )

    valid_df = parsed_df.filter(valid_condition)

    quarantine_df = (
        parsed_df
        .filter(~valid_condition)
        .withColumn(
            "rejection_reason",
            F.lit("Failed Kafka Silver quality validation"),
        )
    )

    return valid_df, quarantine_df


def persist_valid_events(
    spark: SparkSession,
    valid_df: DataFrame,
) -> None:
    """
    Persist valid Kafka sales events into Silver using Delta MERGE.
    """

    if not spark.catalog.tableExists(SILVER_TABLE):
        (
            valid_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(SILVER_TABLE)
        )
        return

    delta_table = DeltaTable.forName(spark, SILVER_TABLE)

    (
        delta_table.alias("target")
        .merge(
            valid_df.alias("source"),
            "target.event_id = source.event_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def persist_quarantine_events(
    spark: SparkSession,
    quarantine_df: DataFrame,
) -> None:
    """
    Persist rejected Kafka sales events into Quarantine using Delta MERGE.
    """

    if not spark.catalog.tableExists(QUARANTINE_TABLE):
        (
            quarantine_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(QUARANTINE_TABLE)
        )
        return

    delta_table = DeltaTable.forName(spark, QUARANTINE_TABLE)

    (
        delta_table.alias("target")
        .merge(
            quarantine_df.alias("source"),
            "target.event_id = source.event_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )