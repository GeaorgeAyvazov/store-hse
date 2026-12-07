"""Ежедневный расчёт витрин магазина на Trino и Iceberg."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook


SQL_DIR = Path("/opt/hw3/sql")
TRINO_CONN_ID = "trino_shop"


def read_sql(filename, day=None):
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    return sql.replace("{{ ds }}", day) if day is not None else sql


def execute_sql(filename, day=None):
    hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
    hook.run(read_sql(filename, day), split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    # Airflow 2.11 включает последний интервал по дате его начала.
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
)
def hw3_shop():
    @task
    def staging():
        execute_sql("staging.sql")

    @task
    def intermediate():
        execute_sql("intermediate.sql")

    @task
    def facts():
        execute_sql("facts.sql", get_current_context()["ds"])

    @task
    def dimensions():
        execute_sql("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
        violations = hook.get_records(read_sql("check_day.sql", day))
        if violations:
            raise AirflowException(f"Проверки за {day} выявили нарушения: {violations}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
