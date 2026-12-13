
# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    TimestampType,
    IntegerType,
    DecimalType,
)

from datetime import date, datetime
from decimal import Decimal

from src.pipelines.silver.transformations import (
    get_sales_with_dimensions,
)

# COMMAND ----------

print("Silver transformation testing initialized.")
