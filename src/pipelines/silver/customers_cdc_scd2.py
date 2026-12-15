
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr


# COMMAND ----------
# 1. Configuration

SOURCE_TABLE = "retail.bronze.customers_cdc_events"

TARGET_TABLE = "customers_scd2"


# COMMAND ----------
# 2. Read Bronze CDC events

@dp.temporary_view
def customers_cdc_scd2_source():
    """
    Reads CDC events incrementally from the Bronze Delta table.
    """
    return spark.readStream.table(SOURCE_TABLE)


# COMMAND ----------
# 3. Create Silver streaming target

dp.create_streaming_table(
    name=TARGET_TABLE,
    comment="Customer history maintained through AUTO CDC SCD Type 2."
)


# COMMAND ----------
# 4. Apply CDC changes using SCD Type 2

dp.create_auto_cdc_flow(
    target=TARGET_TABLE,
    source="customers_cdc_scd2_source",
    keys=["customer_id"],
    sequence_by=col("sequence_num"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type=2
)
