
from pyspark.sql import functions as F


def get_sales_with_dimensions(
    sales_df,
    customers_df,
    products_df,
    stores_df
):
    """
    Enriches sales with dimensional attributes and evaluates
    advanced data quality conditions.

    Parameters:
        sales_df: Silver sales DataFrame.
        customers_df: Bronze customers DataFrame.
        products_df: Bronze products DataFrame.
        stores_df: Bronze stores DataFrame.

    Returns:
        DataFrame enriched with dimensional attributes
        and advanced quality flags.
    """

    sales = sales_df.alias("s")
    customers = customers_df.alias("c")
    products = products_df.alias("p")
    stores = stores_df.alias("st")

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
            & (
                F.col("transaction_date")
                >= F.col("customer_registration_date")
            )
        )
        .withColumn(
            "valid_product_reference",
            F.col("product_created_at").isNotNull()
            & (
                F.col("transaction_date")
                >= F.to_date("product_created_at")
            )
        )
        .withColumn(
            "valid_store_reference",
            F.col("store_opening_date").isNotNull()
            & (
                F.col("transaction_date")
                >= F.col("store_opening_date")
            )
        )
        .withColumn(
            "valid_discount_amount",
            F.round(
                F.col("quantity")
                * F.col("unit_price")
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
