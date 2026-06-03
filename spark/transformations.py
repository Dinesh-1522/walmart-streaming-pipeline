"""Reusable PySpark transformations for Walmart transaction events."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, expr, from_json, to_timestamp, window

from config.settings import METRICS_WATERMARK_DELAY, METRICS_WINDOW_DURATION
from spark.schemas import transaction_schema


def parse_kafka_transactions(kafka_df: DataFrame) -> DataFrame:
    """Decode Kafka bytes and parse the JSON transaction payload."""
    return (
        kafka_df.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_value", "timestamp AS kafka_timestamp")
        .withColumn("parsed", from_json(col("json_value"), transaction_schema))
        .select("kafka_key", "json_value", "kafka_timestamp", "parsed.*")
    )


def clean_transactions(transactions_df: DataFrame) -> DataFrame:
    """Keep records that match the basic business rules."""
    return transactions_df.where(
        (col("transaction_id").isNotNull())
        & (col("store_id").isNotNull())
        & (col("product_id").isNotNull())
        & (col("quantity") > 0)
        & (col("unit_price") > 0)
    )


def enrich_transactions(transactions_df: DataFrame) -> DataFrame:
    """Add fields that make analytics easier."""
    return (
        transactions_df.withColumn("event_timestamp", to_timestamp("event_time"))
        .withColumn("total_amount", expr("round(quantity * unit_price, 2)"))
        .withColumn("sales_date", expr("to_date(event_timestamp)"))
        .withColumn("sales_hour", expr("hour(event_timestamp)"))
        .withColumn("is_large_order", col("total_amount") >= 100)
    )


def aggregate_sales(enriched_df: DataFrame) -> DataFrame:
    """Calculate rolling sales metrics per store and product."""
    return (
        enriched_df.withWatermark("event_timestamp", METRICS_WATERMARK_DELAY)
        .groupBy(
            window(col("event_timestamp"), METRICS_WINDOW_DURATION),
            col("store_id"),
            col("store_city"),
            col("store_state"),
            col("product_id"),
            col("product_name"),
            col("category"),
        )
        .agg(
            expr("sum(quantity) AS units_sold"),
            expr("round(sum(total_amount), 2) AS revenue"),
            expr("count(*) AS transaction_count"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "store_id",
            "store_city",
            "store_state",
            "product_id",
            "product_name",
            "category",
            "units_sold",
            "revenue",
            "transaction_count",
        )
    )
