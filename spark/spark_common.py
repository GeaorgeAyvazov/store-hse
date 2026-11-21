import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException


WINDOW_DAYS = 3
NULL_PARTITION = "__HIVE_DEFAULT_PARTITION__"


def load_window():
    parser = argparse.ArgumentParser()
    parser.add_argument("--load-date", required=True, type=date.fromisoformat)
    load_date = parser.parse_args().load_date
    return load_date - timedelta(days=WINDOW_DAYS), load_date


def spark_session(app_name):
    builder = SparkSession.builder.appName(app_name).config(
        "spark.sql.sources.partitionOverwriteMode", "dynamic"
    )
    s3_settings = {
        "endpoint": "MINIO_ENDPOINT",
        "access.key": "MINIO_ROOT_USER",
        "secret.key": "MINIO_ROOT_PASSWORD",
    }
    for setting, variable in s3_settings.items():
        value = os.environ.get(variable)
        if value:
            builder.config(f"spark.hadoop.fs.s3a.{setting}", value)
    endpoint = os.environ.get("MINIO_ENDPOINT")
    if endpoint:
        builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
        builder.config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(endpoint.startswith("https://")).lower(),
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def storage_path(relative_path):
    root = os.environ.get("SPARK_STORAGE_ROOT", "s3a://de-course")
    return f"{root.rstrip('/')}/{relative_path}"


def jdbc_query(spark, query):
    host = os.environ.get("POSTGRES_HOST", "postgres")
    port = os.environ.get("POSTGRES_PORT", "5432")
    database = os.environ.get("POSTGRES_DB", "shop")
    return (
        spark.read.format("jdbc")
        .option("url", f"jdbc:postgresql://{host}:{port}/{database}")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("query", query)
        .load()
    )


def _path_and_fs(spark, uri):
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def read_table(spark, relative_path):
    uri = storage_path(relative_path)
    try:
        return spark.read.parquet(uri)
    except AnalysisException as error:
        if error.getErrorClass() != "UNABLE_TO_INFER_SCHEMA":
            raise
        # An empty partitioned table has no data files from which to infer its schema.
        return spark.read.parquet(f"{uri}/_schema")


def sink_has_data(spark, relative_path):
    uri = storage_path(relative_path)
    path, fs = _path_and_fs(spark, uri)
    if not fs.exists(path):
        return False
    try:
        return bool(spark.read.parquet(uri).take(1))
    except AnalysisException as error:
        if error.getErrorClass() != "UNABLE_TO_INFER_SCHEMA":
            raise
        return False


def read_window(spark, relative_path, partition_column, start, end, include_null=False):
    table = read_table(spark, relative_path)
    partition = F.col(partition_column)
    in_window = (partition >= F.lit(start)) & (partition < F.lit(end))
    if include_null:
        in_window = in_window | partition.isNull()
    # An S3 table containing only the default partition has no date to infer.
    return table.filter(in_window).withColumn(partition_column, partition.cast("date"))


def write_snapshot(df, relative_path):
    uri = storage_path(relative_path)
    df.write.mode("overwrite").parquet(uri)
    print(f"Wrote {uri}")


def write_partitioned(df, relative_path, partition_column, *, window=None, include_null=False):
    uri = storage_path(relative_path)
    path, fs = _path_and_fs(df.sparkSession, uri)
    partition_prefix = f"{partition_column}="
    existing = {}
    if window is not None and fs.exists(path):
        start, end = window
        values = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days)]
        if include_null:
            values.append(NULL_PARTITION)
        for status in fs.listStatus(path):
            name = status.getPath().getName()
            if status.isDirectory() and name.startswith(partition_prefix):
                value = name[len(partition_prefix):]
                if value in values:
                    existing[value] = status.getPath()

    # Dynamic overwrite replaces only partitions produced by this write. Remove an
    # in-window partition if it became empty, including the pending-payment partition.
    if existing:
        df.persist()
    try:
        if existing:
            written = {
                NULL_PARTITION if row[0] is None else row[0].isoformat()
                for row in df.select(partition_column).distinct().collect()
            }
        df.write.mode("overwrite").partitionBy(partition_column).parquet(uri)
        if existing:
            for value in existing.keys() - written:
                if not fs.delete(existing[value], True):
                    raise OSError(f"Could not remove empty partition {existing[value]}")

        if not any(
            status.isDirectory() and status.getPath().getName().startswith(partition_prefix)
            for status in fs.listStatus(path)
        ):
            df.limit(0).write.mode("overwrite").parquet(f"{uri}/_schema")
    finally:
        if existing:
            df.unpersist()
    print(f"Wrote {uri}")
