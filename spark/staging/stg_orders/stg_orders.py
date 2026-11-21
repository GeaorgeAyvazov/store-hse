from pyspark.sql import functions as F

from spark_common import load_window, read_window, spark_session, write_partitioned


def stage_orders(orders):
    return orders.select(
        "order_id",
        "customer_id",
        F.col("order_created_at").cast("timestamp").alias("ordered_at"),
        F.to_date("order_created_at").alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total_amount").alias("order_amount"),
        (F.col("status") == "test").alias("is_test_order"),
    )


def main():
    start, end = load_window()
    spark = spark_session("stg-orders")
    try:
        orders = read_window(spark, "raw/orders", "order_created_dt", start, end)
        write_partitioned(
            stage_orders(orders), "staging/stg_orders", "order_date", window=(start, end)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
