from pyspark.sql import functions as F

from spark_common import load_window, read_window, spark_session, write_partitioned


def join_order_payments(orders, payments):
    status = F.col("payment_status")
    success = status == "success"
    refund = F.col("is_refund")
    successful_payment = success & ~refund
    amount = F.col("amount")

    order_payments = payments.groupBy("order_id").agg(
        F.count(F.when(successful_payment, 1)).alias("successful_payments_count"),
        F.sum(F.when(successful_payment, amount)).alias("paid_amount"),
        (-F.sum(F.when(refund, amount))).alias("refunded_amount"),
        F.min(F.when(successful_payment, F.col("paid_at"))).alias("first_paid_at"),
        F.count(F.when(success, 1)).alias("success_operations_count"),
        F.count(F.when(status == "failed", 1)).alias("failed_operations_count"),
        F.count(F.when(status == "pending", 1)).alias("pending_operations_count"),
    )

    zero = F.lit(0)
    successful_count = F.coalesce(F.col("successful_payments_count"), zero)
    paid_amount = F.coalesce(F.col("paid_amount"), zero)
    refunded_amount = F.coalesce(F.col("refunded_amount"), zero)
    is_confirmed = (F.col("order_status") == "paid") & (successful_count > 0)

    return orders.join(order_payments, on="order_id", how="left").select(
        "order_id",
        "customer_id",
        "ordered_at",
        "order_date",
        "order_status",
        "order_amount",
        "is_test_order",
        successful_count.alias("successful_payments_count"),
        paid_amount.alias("paid_amount"),
        refunded_amount.alias("refunded_amount"),
        (paid_amount - refunded_amount).alias("net_paid_amount"),
        "first_paid_at",
        is_confirmed.alias("is_confirmed"),
        F.coalesce(F.col("success_operations_count"), zero).alias("success_operations_count"),
        F.coalesce(F.col("failed_operations_count"), zero).alias("failed_operations_count"),
        F.coalesce(F.col("pending_operations_count"), zero).alias("pending_operations_count"),
    )


def main():
    start, end = load_window()
    spark = spark_session("int-orders-with-payments")
    try:
        orders = read_window(spark, "staging/stg_orders", "order_date", start, end)
        payments = read_window(
            spark, "staging/stg_payments", "paid_dt", start, end, include_null=True
        )
        write_partitioned(
            join_order_payments(orders, payments),
            "intermediate/int_orders_with_payments",
            "order_date",
            window=(start, end),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
