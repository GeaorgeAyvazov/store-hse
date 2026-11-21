from spark_common import jdbc_query, spark_session, write_snapshot


def main():
    spark = spark_session("load-customers")
    try:
        # Маленький справочник заменяется целиком, даже если изменились старые записи.
        # Поэтому окно в три дня, партиционирование и проверка приёмника не нужны.
        query = """
            SELECT customer_id, registered_at, city, acquisition_channel
            FROM public.customers
        """
        write_snapshot(jdbc_query(spark, query), "raw/customers")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
