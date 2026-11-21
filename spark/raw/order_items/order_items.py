from spark_common import jdbc_query, spark_session, write_snapshot


def main():
    spark = spark_session("load-order-items")
    try:
        # У позиции заказа нет собственной даты создания или изменения для фильтра по окну.
        query = """
            SELECT order_id, product_id, quantity, unit_price, discount_amount
            FROM public.order_items
        """
        write_snapshot(jdbc_query(spark, query), "raw/order_items")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
