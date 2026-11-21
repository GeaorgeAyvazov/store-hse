from pyspark.sql import functions as F

from spark_common import load_window, read_window, spark_session, write_partitioned


def order_facts(orders):
    return orders.filter(~F.col("is_test_order")).select(
        "order_id",
        "customer_id",
        "order_date",
        "ordered_at",
        "order_status",
        "order_amount",
        "paid_amount",
        "refunded_amount",
        "net_paid_amount",
        "successful_payments_count",
        "first_paid_at",
        "is_confirmed",
    )


def main():
    start, end = load_window()
    spark = spark_session("fct-orders")
    try:
        orders = read_window(
            spark, "intermediate/int_orders_with_payments", "order_date", start, end
        )
        write_partitioned(
            order_facts(orders), "marts/fct_orders", "order_date", window=(start, end)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
