from pyspark.sql import functions as F

from spark_common import load_window, read_window, spark_session, write_partitioned


def stage_payments(payments):
    return payments.select(
        "payment_id",
        "order_id",
        "paid_at",
        "payment_status",
        "amount",
        ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias(
            "is_refund"
        ),
        F.to_date("paid_at").alias("paid_dt"),
    )


def main():
    start, end = load_window()
    spark = spark_session("stg-payments")
    try:
        payments = read_window(
            spark, "raw/payments", "paid_dt", start, end, include_null=True
        )
        write_partitioned(
            stage_payments(payments),
            "staging/stg_payments",
            "paid_dt",
            window=(start, end),
            include_null=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
