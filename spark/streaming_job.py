"""Main PySpark Structured Streaming job."""

from __future__ import annotations

import argparse

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from config.settings import (
    ENRICHED_CHECKPOINT_PATH,
    ENRICHED_TRANSACTIONS_PATH,
    KAFKA_BOOTSTRAP_SERVERS_DOCKER,
    METRICS_CHECKPOINT_PATH,
    RAW_CHECKPOINT_PATH,
    RAW_TRANSACTIONS_PATH,
    SALES_METRICS_PATH,
    TRANSACTIONS_TOPIC,
)
from spark.transformations import aggregate_sales, clean_transactions, enrich_transactions, parse_kafka_transactions


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("walmart-streaming-pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def write_delta_stream(df, path, checkpoint_path, output_mode="append"):
    return (
        df.writeStream.format("delta")
        .outputMode(output_mode)
        .option("checkpointLocation", str(checkpoint_path))
        .option("path", str(path))
        .trigger(processingTime="10 seconds")
        .start()
    )


def run(bootstrap_servers: str, topic: str) -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    raw_transactions = parse_kafka_transactions(kafka_df)
    clean_df = clean_transactions(raw_transactions)
    enriched_df = enrich_transactions(clean_df)
    metrics_df = aggregate_sales(enriched_df)

    queries = [
        write_delta_stream(raw_transactions, RAW_TRANSACTIONS_PATH, RAW_CHECKPOINT_PATH),
        write_delta_stream(enriched_df, ENRICHED_TRANSACTIONS_PATH, ENRICHED_CHECKPOINT_PATH),
        write_delta_stream(metrics_df, SALES_METRICS_PATH, METRICS_CHECKPOINT_PATH, output_mode="append"),
    ]

    print("Spark streaming job is running. Stop with Ctrl+C.")
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS_DOCKER)
    parser.add_argument("--topic", default=TRANSACTIONS_TOPIC)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.bootstrap_servers, args.topic)
