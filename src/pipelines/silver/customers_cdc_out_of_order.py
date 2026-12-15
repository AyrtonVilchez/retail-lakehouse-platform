
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr


# 1. Configuration

SOURCE_TABLE = "retail.bronze.customers_cdc_out_of_order"
TARGET_TABLE = "customers_out_of_order_scd2"


# 2. Read Bronze CDC events

@dp.temporary_view
def customers_cdc_out_of_order_source():
    """
    Reads CDC events incrementally from the Bronze Delta table.
    """
    return spark.readStream.table(SOURCE_TABLE)


# 3. Create Silver streaming target

dp.create_streaming_table(
    name=TARGET_TABLE,
    comment="Customer history maintained from out-of-order CDC events."
)


# 4. Apply CDC changes using sequence_num

dp.create_auto_cdc_flow(
    target=TARGET_TABLE,
    source="customers_cdc_out_of_order_source",
    keys=["customer_id"],
    sequence_by=col("sequence_num"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num", "arrival_order"],
    stored_as_scd_type=2
)
