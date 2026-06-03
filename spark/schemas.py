"""Spark schemas used by the streaming job."""

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


transaction_schema = StructType(
    [
        StructField("transaction_id", StringType(), nullable=False),
        StructField("store_id", StringType(), nullable=False),
        StructField("store_city", StringType(), nullable=False),
        StructField("store_state", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=False),
        StructField("product_name", StringType(), nullable=False),
        StructField("category", StringType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("unit_price", DoubleType(), nullable=False),
        StructField("payment_method", StringType(), nullable=False),
        StructField("event_time", StringType(), nullable=False),
    ]
)
