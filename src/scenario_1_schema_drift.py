
import argparse
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    full_schema = f"{args.catalog}.{args.schema}"

    df = spark.table(f"{full_schema}.orders_bronze")

    # Fails: upstream renamed 'order_amount' -> 'total_amount'
    silver = df.select(
        "order_id",
        "customer_id",
        F.col("total_amount").cast("double").alias("gross_amount"),
        "order_date",
    )
    silver.write.mode("overwrite").saveAsTable(f"{full_schema}.orders_silver_s1")


if __name__ == "__main__":
    main()