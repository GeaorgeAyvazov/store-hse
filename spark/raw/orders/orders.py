from pyspark.sql import functions as F

from spark_common import jdbc_query, load_window, sink_has_data, spark_session, write_partitioned


def main():
    start, end = load_window()
    spark = spark_session("load-orders")
    try:
        path = "raw/orders"
        query = """
            SELECT order_id, customer_id, order_created_at, status, total_amount
            FROM public.orders
        """
        window = None
        if sink_has_data(spark, path):
            window = (start, end)
            query += f"""
                WHERE order_created_at >= DATE '{start}'
                  AND order_created_at < DATE '{end}'
            """

        orders = jdbc_query(spark, query).withColumn("order_created_dt", F.to_date("order_created_at"))
        # Динамическая перезапись заменяет партиции окна и сохраняет остальную историю.
        write_partitioned(orders, path, "order_created_dt", window=window)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
