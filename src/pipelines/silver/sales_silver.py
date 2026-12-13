
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from src.pipelines.silver.quality_rules import (
    QUALITY_RULES,
    VALID_RECORD_CONDITION,
)


SOURCE_TABLE = "retail.bronze.historical_sales"

@dp.materialized_view(name="sales_silver")
@dp.expect_all_or_drop(QUALITY_RULES)
def sales_silver():
    """
    Silver layer:
    Keeps only records that satisfy all data quality rules.
    """
    return spark.read.table(SOURCE_TABLE)


@dp.materialized_view(name="sales_quarantine")
def sales_quarantine():
    """
    Quarantine layer:
    Preserves records that fail at least one quality rule.
    """
    source_df = spark.read.table(SOURCE_TABLE)

    valid_condition = F.coalesce(
        F.expr(VALID_RECORD_CONDITION),
        F.lit(False)
    )

    return source_df.filter(~valid_condition)


def _get_sales_with_dimensions(
    sales_df=None,
    customers_df=None,
    products_df=None,
    stores_df=None
):
    sales = (
        sales_df
        if sales_df is not None
        else spark.read.table("retail.silver.sales_silver")
    ).alias("s")

    customers = (
        customers_df
        if customers_df is not None
        else spark.read.table("retail.bronze.customers")
    ).alias("c")

    products = (
        products_df
        if products_df is not None
        else spark.read.table("retail.bronze.products")
    ).alias("p")

    stores = (
        stores_df
        if stores_df is not None
        else spark.read.table("retail.bronze.stores")
    ).alias("st")

    df = (
        sales
        .join(
            customers,
            F.col("s.customer_id") == F.col("c.customer_id"),
            "left"
        )
        .join(
            products,
            F.col("s.product_id") == F.col("p.product_id"),
            "left"
        )
        .join(
            stores,
            F.col("s.store_id") == F.col("st.store_id"),
            "left"
        )
    )

    return (
        df
        .select(
            "s.*",
            F.col("c.registration_date").alias("customer_registration_date"),
            F.col("c.customer_segment").alias("customer_segment"),
            F.col("p.created_at").alias("product_created_at"),
            F.col("p.category").alias("product_category"),
            F.col("st.opening_date").alias("store_opening_date"),
            F.col("st.store_type").alias("store_type")
        )
        .withColumn(
            "valid_customer_reference",
            F.col("customer_registration_date").isNotNull()
            & (F.col("transaction_date") >= F.col("customer_registration_date"))
        )
        .withColumn(
            "valid_product_reference",
            F.col("product_created_at").isNotNull()
            & (F.col("transaction_date") >= F.to_date("product_created_at"))
        )
        .withColumn(
            "valid_store_reference",
            F.col("store_opening_date").isNotNull()
            & (F.col("transaction_date") >= F.col("store_opening_date"))
        )
        .withColumn(
            "valid_discount_amount",
            F.round(
                F.col("quantity") * F.col("unit_price")
                * F.col("discount_percent") / 100,
                2
            ) == F.col("discount_amount")
        )
        .withColumn(
            "valid_total_amount",
            F.round(
                F.col("quantity") * F.col("unit_price")
                - F.col("discount_amount"),
                2
            ) == F.col("total_amount")
        )
        .withColumn(
            "valid_advanced_quality",
            F.col("valid_customer_reference")
            & F.col("valid_product_reference")
            & F.col("valid_store_reference")
            & F.col("valid_discount_amount")
            & F.col("valid_total_amount")
        )
    )

@dp.materialized_view(name="sales_silver_enriched")
def sales_silver_enriched():
    df = _get_sales_with_dimensions()

    valid_condition = F.coalesce(
        F.col("valid_advanced_quality"),
        F.lit(False)
    )

    return (
        df
        .filter(valid_condition)
        .withColumn("payment_method", F.upper(F.trim("payment_method")))
        .withColumn("sales_channel", F.upper(F.trim("sales_channel")))
        .withColumn("transaction_status", F.upper(F.trim("transaction_status")))
        .withColumn("currency", F.upper(F.trim("currency")))
    )


@dp.materialized_view(name="sales_advanced_quarantine")
def sales_advanced_quarantine():
    df = _get_sales_with_dimensions()

    valid_condition = F.coalesce(
        F.col("valid_advanced_quality"),
        F.lit(False)
    )

    return df.filter(~valid_condition)


@dp.materialized_view(name="sales_quality_metrics")
def sales_quality_metrics():
    df = _get_sales_with_dimensions()

    return df.agg(
        F.count("*").alias("total_records"),
        F.sum(
            F.when(F.col("valid_advanced_quality"), 1).otherwise(0)
        ).alias("valid_records"),
        F.sum(
            F.when(~F.coalesce(F.col("valid_advanced_quality"), F.lit(False)), 1)
            .otherwise(0)
        ).alias("rejected_records"),
        F.sum(
            F.when(~F.col("valid_customer_reference"), 1).otherwise(0)
        ).alias("invalid_customer_reference"),
        F.sum(
            F.when(~F.col("valid_product_reference"), 1).otherwise(0)
        ).alias("invalid_product_reference"),
        F.sum(
            F.when(~F.col("valid_store_reference"), 1).otherwise(0)
        ).alias("invalid_store_reference"),
        F.sum(
            F.when(~F.coalesce(F.col("valid_discount_amount"), F.lit(False)), 1)
            .otherwise(0)
        ).alias("invalid_discount_amount"),
        F.sum(
            F.when(~F.coalesce(F.col("valid_total_amount"), F.lit(False)), 1)
            .otherwise(0)
        ).alias("invalid_total_amount")
    )