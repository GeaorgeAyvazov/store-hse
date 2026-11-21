from spark_common import jdbc_query, spark_session, write_snapshot


def main():
    spark = spark_session("load-product-categories")
    try:
        query = """
            SELECT category_id, parent_category_id, category_name
            FROM public.product_categories
        """
        write_snapshot(jdbc_query(spark, query), "raw/product_categories")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
