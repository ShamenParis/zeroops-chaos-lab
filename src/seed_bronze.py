import argparse
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    full_schema = f"{args.catalog}.{args.schema}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {full_schema}")

    # Trap 1: Column renamed upstream from 'order_amount' -> 'total_amount'
    # Trap 2: Dirty string 'N/A' inside 'discount_pct'
    orders_data = [
        (1001, "C001", 120.50, "10.0", "2026-12-01"),
        (1002, "C002", 85.00, "N/A", "2026-12-01"),
        (1003, "C003", 250.00, "5.0", "2026-12-02"),
        (1004, "C001", 40.00, "0.0", "2026-12-02"),
    ]
    orders_df = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "total_amount", "discount_pct", "order_date"],
    )
    orders_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{full_schema}.orders_bronze"
    )
    spark.sql(
        f"COMMENT ON TABLE {full_schema}.orders_bronze IS "
        "'Raw customer orders. total_amount replaced legacy order_amount.'"
    )

    # Trap 3: Duplicate customer_id 'C001' with two updated_at versions
    customers_data = [
        ("C001", "Alice", "Leicester", "2026-11-01"),
        ("C001", "Alice", "Derby", "2026-12-01"),
        ("C002", "Bob", "London", "2026-11-15"),
        ("C003", "Charlie", "Manchester", "2026-11-20"),
    ]
    customers_df = spark.createDataFrame(
        customers_data,
        ["customer_id", "customer_name", "city", "updated_at"],
    )
    customers_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{full_schema}.customers_bronze"
    )
    spark.sql(
        f"COMMENT ON TABLE {full_schema}.customers_bronze IS "
        "'Append-only customer history. Latest record per customer_id is max(updated_at).'"
    )


if __name__ == "__main__":
    main()