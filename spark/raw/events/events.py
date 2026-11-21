from pyspark.sql import functions as F

from spark_common import jdbc_query, load_window, sink_has_data, spark_session, write_partitioned


def main():
    start, end = load_window()
    spark = spark_session("load-events")
    try:
        path = "raw/events"
        query = """
            SELECT event_id, customer_id, event_time, event_type, product_id, session_id
            FROM public.events
        """
        window = None
        if sink_has_data(spark, path):
            window = (start, end)
            query += f"""
                WHERE event_time >= DATE '{start}'
                  AND event_time < DATE '{end}'
            """

        # В источнике event_time объявлен NOT NULL, так что все строки имеют дату партиции.
        events = jdbc_query(spark, query).withColumn("event_dt", F.to_date("event_time"))
        write_partitioned(events, path, "event_dt", window=window)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
