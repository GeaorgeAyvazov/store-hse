from pyspark.sql import functions as F

from spark_common import jdbc_query, load_window, sink_has_data, spark_session, write_partitioned


def main():
    start, end = load_window()
    spark = spark_session("load-payments")
    try:
        path = "raw/payments"
        query = """
            SELECT payment_id, order_id, paid_at, payment_status, amount
            FROM public.payments
        """
        window = None
        if sink_has_data(spark, path):
            window = (start, end)
            query += f"""
                WHERE ((paid_at >= DATE '{start}' AND paid_at < DATE '{end}')
                       OR paid_at IS NULL)
            """

        payments = jdbc_query(spark, query).withColumn("paid_dt", F.to_date("paid_at"))
        # paid_at IS NULL попадает в __HIVE_DEFAULT_PARTITION__. Её обновляем при
        # каждом запуске вместе с окном, сохраняя партиции остальных дат.
        write_partitioned(payments, path, "paid_dt", window=window, include_null=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
