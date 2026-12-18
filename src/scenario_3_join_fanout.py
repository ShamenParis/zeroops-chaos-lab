
import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    full_schema = f"{args.catalog}.{args.schema}"

    orders = spark.table(f"{full_schema}.orders_bronze")
    customers_history = spark.table(f"{full_schema}.customers_bronze")

    # customers_bronze is append-only history; latest record per customer_id is max(updated_at)
    latest = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    customers = (
        customers_history.withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    enriched = orders.join(customers, on="customer_id", how="left")

    in_count = orders.count()
    out_count = enriched.count()
    if out_count != in_count:
        raise ValueError(
            f"Row count mismatch after customer join: expected {in_count}, got {out_count}"
        )

    enriched.write.mode("overwrite").saveAsTable(f"{full_schema}.orders_enriched_s3")


if __name__ == "__main__":
    main()