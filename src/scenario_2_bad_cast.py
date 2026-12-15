
import argparse
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "true")
    full_schema = f"{args.catalog}.{args.schema}"

    df = spark.table(f"{full_schema}.orders_bronze")

    # Fails under ANSI mode because row 1002 has discount_pct = 'N/A'
    silver = df.withColumn(
        "net_amount",
        F.col("total_amount") * (1 - F.col("discount_pct").cast("double") / 100.0),
    )
    silver.write.mode("overwrite").saveAsTable(f"{full_schema}.orders_silver_s2")


if __name__ == "__main__":
    main()