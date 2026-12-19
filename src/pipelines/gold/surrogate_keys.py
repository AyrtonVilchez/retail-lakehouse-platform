
"""Deterministic surrogate key generation for Gold dimensions."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_surrogate_key(
    df: DataFrame,
    natural_key: str,
    surrogate_key: str,
) -> DataFrame:
    """
    Generate a deterministic 64-bit surrogate key
    from a dimension's natural key.
    """
    return df.withColumn(
        surrogate_key,
        F.xxhash64(F.col(natural_key)),
    )
