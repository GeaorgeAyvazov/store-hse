"""Verify the store_hse Spark pipeline for one load date."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from spark_common import jdbc_query, read_table, read_window, spark_session, storage_path


PARTITIONS = {
    "raw/orders": "order_created_dt",
    "raw/payments": "paid_dt",
    "raw/events": "event_dt",
    "staging/stg_orders": "order_date",
    "staging/stg_payments": "paid_dt",
    "intermediate/int_orders_with_payments": "order_date",
    "marts/fct_orders": "order_date",
}


SNAPSHOTS = {
    "customers": ("customer_id, registered_at, city, acquisition_channel", ("customer_id",)),
    "products": ("product_id, category, brand, product_name", ("product_id",)),
    "product_categories": ("category_id, parent_category_id, category_name", ("category_id",)),
    "order_items": (
        "order_id, product_id, quantity, unit_price, discount_amount", ("order_id", "product_id"),
    ),
}


STAGING_ORDERS_SQL = """
    SELECT order_id, customer_id, CAST(order_created_at AS timestamp) AS ordered_at,
           CAST(order_created_at AS date) AS order_date, status AS order_status,
           total_amount AS order_amount, status = 'test' AS is_test_order
    FROM checked_raw_orders
"""

STAGING_PAYMENTS_SQL = """
    SELECT payment_id, order_id, paid_at, payment_status, amount,
           payment_status = 'success' AND amount < 0 AS is_refund,
           CAST(paid_at AS date) AS paid_dt
    FROM checked_raw_payments
"""

INTERMEDIATE_SQL = """
    WITH totals AS (
        SELECT order_id,
               COUNT(*) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                   AS successful_payments_count,
               SUM(amount) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                   AS paid_amount,
               -SUM(amount) FILTER (WHERE is_refund) AS refunded_amount,
               MIN(paid_at) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                   AS first_paid_at,
               COUNT(*) FILTER (WHERE payment_status = 'success') AS success_operations_count,
               COUNT(*) FILTER (WHERE payment_status = 'failed') AS failed_operations_count,
               COUNT(*) FILTER (WHERE payment_status = 'pending') AS pending_operations_count
        FROM checked_stg_payments
        GROUP BY order_id
    )
    SELECT o.*,
           COALESCE(p.successful_payments_count, 0) AS successful_payments_count,
           COALESCE(p.paid_amount, 0) AS paid_amount,
           COALESCE(p.refunded_amount, 0) AS refunded_amount,
           COALESCE(p.paid_amount, 0) - COALESCE(p.refunded_amount, 0) AS net_paid_amount,
           p.first_paid_at,
           o.order_status = 'paid' AND COALESCE(p.successful_payments_count, 0) > 0
               AS is_confirmed,
           COALESCE(p.success_operations_count, 0) AS success_operations_count,
           COALESCE(p.failed_operations_count, 0) AS failed_operations_count,
           COALESCE(p.pending_operations_count, 0) AS pending_operations_count
    FROM checked_stg_orders o
    LEFT JOIN totals p ON o.order_id = p.order_id
"""

FACT_SQL = """
    SELECT order_id, customer_id, order_date, ordered_at, order_status, order_amount,
           paid_amount, refunded_amount, net_paid_amount, successful_payments_count,
           first_paid_at, is_confirmed
    FROM checked_intermediate
    WHERE NOT is_test_order
"""


def outside_partitions(spark, start, end):
    """Record existing Parquet objects in the partitions the jobs must preserve."""
    jvm = spark.sparkContext._jvm
    config = spark.sparkContext._jsc.hadoopConfiguration()
    fingerprint = {}
    raw_bootstrap = []
    for table, column in PARTITIONS.items():
        path = jvm.org.apache.hadoop.fs.Path(storage_path(table))
        filesystem = path.getFileSystem(config)
        untouched = {}
        fingerprint[table] = untouched
        partition_paths = []
        if filesystem.exists(path):
            partition_paths = [
                status.getPath()
                for status in filesystem.listStatus(path)
                if status.isDirectory() and status.getPath().getName().startswith(f"{column}=")
            ]
        if not partition_paths and table.startswith("raw/"):
            raw_bootstrap.append(table)

        for partition_path in partition_paths:
            name = partition_path.getName()
            value = name.split("=", 1)[1]
            if value == "__HIVE_DEFAULT_PARTITION__" and column == "paid_dt":
                continue
            if value != "__HIVE_DEFAULT_PARTITION__" and start <= date.fromisoformat(value) < end:
                continue

            parquet_files = []
            iterator = filesystem.listFiles(partition_path, True)
            while iterator.hasNext():
                file = iterator.next()
                if file.getPath().getName().endswith(".parquet"):
                    parquet_files.append(
                        [str(file.getPath()), file.getLen(), file.getModificationTime()]
                    )
            untouched[name] = sorted(parquet_files)
    return {"partitions": fingerprint, "raw_bootstrap": raw_bootstrap}


def verify_outside_partitions(before, after):
    # A first raw load can create historical partitions. Existing ones must survive.
    raw_bootstrap = set(before["raw_bootstrap"])
    for table, partitions in before["partitions"].items():
        current = after["partitions"][table]
        changed = {name for name, files in partitions.items() if current.get(name) != files}
        if table not in raw_bootstrap:
            changed.update(current.keys() - partitions.keys())
        if changed:
            raise AssertionError(f"{table}: changed partitions outside the window: {sorted(changed)}")
    print("PASS existing partitions outside the window are unchanged", flush=True)


def verify_rows(label, actual, expected, key, strict_types):
    if set(actual.columns) != set(expected.columns) or len(actual.columns) != len(expected.columns):
        raise AssertionError(f"{label}: expected columns {expected.columns}, got {actual.columns}")
    for field in strict_types:
        actual_type = actual.schema[field].dataType
        expected_type = expected.schema[field].dataType
        if actual_type != expected_type:
            raise AssertionError(f"{label}.{field}: expected {expected_type}, got {actual_type}")

    counts = actual.agg(
        F.count("*").alias("rows"), F.count_distinct(*key).alias("distinct_keys")
    ).first()
    if counts.rows != counts.distinct_keys:
        raise AssertionError(f"{label}: duplicate or null values in {', '.join(key)}")
    expected_count = expected.count()
    if counts.rows != expected_count:
        raise AssertionError(f"{label}: expected {expected_count} rows, got {counts.rows}")

    # With equal row counts, a one-way multiset difference also proves equality.
    if actual.select(*expected.columns).exceptAll(expected).take(1):
        raise AssertionError(f"{label}: row values differ from the reference query")
    print(f"PASS {label}: {counts.rows} rows, unique {', '.join(key)}, values match", flush=True)


def verify_snapshots(spark):
    for table, (columns, key) in SNAPSHOTS.items():
        relative_path = f"raw/{table}"
        expected = jdbc_query(spark, f"SELECT {columns} FROM public.{table}")
        verify_rows(relative_path, read_table(spark, relative_path), expected, key, ())


def verify_pipeline(spark, start, end):
    order_source = jdbc_query(
        spark,
        f"""
        SELECT order_id, customer_id, order_created_at, status, total_amount,
               CAST(order_created_at AS date) AS order_created_dt
        FROM public.orders
        WHERE order_created_at >= TIMESTAMP '{start}' AND order_created_at < TIMESTAMP '{end}'
        """,
    )
    payment_source = jdbc_query(
        spark,
        f"""
        SELECT payment_id, order_id, paid_at, payment_status, amount,
               CAST(paid_at AS date) AS paid_dt
        FROM public.payments
        WHERE ((paid_at >= TIMESTAMP '{start}' AND paid_at < TIMESTAMP '{end}') OR paid_at IS NULL)
        """,
    )
    event_source = jdbc_query(
        spark,
        f"""
        SELECT event_id, customer_id, event_time, event_type, product_id, session_id,
               CAST(event_time AS date) AS event_dt
        FROM public.events
        WHERE event_time >= TIMESTAMP '{start}' AND event_time < TIMESTAMP '{end}'
        """,
    )
    checks = [
        ("raw/orders", order_source, "order_id", ("order_created_dt",), "checked_raw_orders"),
        ("raw/payments", payment_source, "payment_id", ("paid_dt",), "checked_raw_payments"),
        ("raw/events", event_source, "event_id", ("event_dt",), None),
        (
            "staging/stg_orders", STAGING_ORDERS_SQL, "order_id",
            ("ordered_at", "order_date", "is_test_order"), "checked_stg_orders",
        ),
        (
            "staging/stg_payments", STAGING_PAYMENTS_SQL, "payment_id",
            ("paid_dt", "is_refund"), "checked_stg_payments",
        ),
        (
            "intermediate/int_orders_with_payments", INTERMEDIATE_SQL, "order_id",
            ("order_date", "is_confirmed"), "checked_intermediate",
        ),
        ("marts/fct_orders", FACT_SQL, "order_id", ("order_date", "is_confirmed"), None),
    ]
    cached = []
    try:
        for table, expected, key, types, view in checks:
            column = PARTITIONS[table]
            actual = read_window(
                spark, table, column, start, end, include_null=column in {"paid_dt", "event_dt"}
            )
            actual.cache()
            cached.append(actual)
            if isinstance(expected, str):
                expected = spark.sql(expected)
            verify_rows(table, actual, expected, (key,), types)
            if view:
                actual.createOrReplaceTempView(view)
    finally:
        for actual in cached:
            actual.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load-date", required=True, type=date.fromisoformat)
    snapshot = parser.add_mutually_exclusive_group()
    snapshot.add_argument("--write-outside-snapshot", type=Path)
    snapshot.add_argument("--compare-outside-snapshot", type=Path)
    args = parser.parse_args()
    start, end = args.load_date - timedelta(days=3), args.load_date

    spark = spark_session("check-store-hse")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.write_outside_snapshot:
            snapshot_data = outside_partitions(spark, start, end)
            args.write_outside_snapshot.write_text(json.dumps(snapshot_data), encoding="utf-8")
            return
        verify_snapshots(spark)
        verify_pipeline(spark, start, end)
        if args.compare_outside_snapshot:
            before = json.loads(args.compare_outside_snapshot.read_text(encoding="utf-8"))
            verify_outside_partitions(before, outside_partitions(spark, start, end))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
