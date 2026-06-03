"""Print row counts for the Delta tables produced by the streaming job."""

from pyspark.sql import SparkSession

from config.settings import ENRICHED_TRANSACTIONS_PATH, RAW_TRANSACTIONS_PATH, SALES_METRICS_PATH


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("walmart-delta-verification")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def count_delta_table(spark: SparkSession, name: str, path) -> None:
    count = spark.read.format("delta").load(str(path)).count()
    print(f"{name}: {count}")


if __name__ == "__main__":
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    count_delta_table(spark, "raw_transactions", RAW_TRANSACTIONS_PATH)
    count_delta_table(spark, "enriched_transactions", ENRICHED_TRANSACTIONS_PATH)
    count_delta_table(spark, "sales_metrics", SALES_METRICS_PATH)

    spark.stop()
