from spark_common import jdbc_query, spark_session, write_snapshot


def main():
    spark = spark_session("load-products")
    try:
        query = """
            SELECT product_id, category, brand, product_name
            FROM public.products
        """
        write_snapshot(jdbc_query(spark, query), "raw/products")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
