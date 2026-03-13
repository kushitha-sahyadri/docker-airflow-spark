from __future__ import annotations

import argparse
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def transform(df: DataFrame) -> DataFrame:
    """Apply baseline cleansing and enrichment transformations."""
    cleaned = (
        df.dropDuplicates()
        .dropna(how="all")
        .dropna(subset=["customer_id", "name"])
        .fillna({"email": "unknown@example.com", "country": "UNKNOWN", "spend": 0.0})
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("processed_date", F.to_date("processed_at"))
    )
    return cleaned


def run(input_path: str, output_path: str, app_name: str = "raw_to_delta", mode: str = "append") -> None:
    spark = build_spark_session(app_name)

    raw_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    transformed_df = transform(raw_df)

    (
        transformed_df.write.format("delta")
        .mode(mode)
        .option("mergeSchema", "true")
        .partitionBy("processed_date")
        .save(output_path)
    )

    spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Process raw input dataset into Delta format")
    parser.add_argument("--input", required=True, help="Path to source CSV file or directory")
    parser.add_argument("--output", required=True, help="Path where Delta table will be written")
    parser.add_argument("--app-name", default="raw_to_delta", help="Spark app name")
    parser.add_argument("--mode", default="append", choices=["append", "overwrite"], help="Delta write mode")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(input_path=args.input, output_path=args.output, app_name=args.app_name, mode=args.mode)
