
import argparse
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    full_schema = f"{args.catalog}.{args.schema}"

    orders = spark.table(f"{full_schema}.orders_bronze")
    customers = spark.table(f"{full_schema}.customers_bronze")

    # Bug: customers_bronze has duplicate customer_id rows, causing a join fan-out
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