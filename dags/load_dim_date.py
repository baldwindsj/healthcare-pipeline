"""
Populate dim_date with every calendar day from 1900-01-01 to 2035-12-31.
Generated programmatically — no source CSV.
Date keys use YYYYMMDD integer format for fast joins and natural sorting.
"""
from datetime import datetime, timedelta
import os

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator

HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]
TARGET_TABLE = "dim_date"
START_DATE = "1900-01-01"
END_DATE = "2035-12-31"

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def generate_date_dimension(**context):
    """Build a DataFrame with one row per day in the range."""
    dates = pd.date_range(start=START_DATE, end=END_DATE, freq="D")
    df = pd.DataFrame({"full_date": dates})

    df["date_key"] = df["full_date"].dt.strftime("%Y%m%d").astype(int)
    df["year"] = df["full_date"].dt.year
    df["quarter"] = df["full_date"].dt.quarter
    df["month"] = df["full_date"].dt.month
    df["month_name"] = df["full_date"].dt.strftime("%B")
    df["day"] = df["full_date"].dt.day
    df["day_of_week"] = df["full_date"].dt.dayofweek  # Monday=0
    df["day_name"] = df["full_date"].dt.strftime("%A")
    df["is_weekend"] = df["day_of_week"].isin([5, 6])
    df["full_date"] = df["full_date"].dt.date

    # Column order to match the table definition
    df = df[[
        "date_key", "full_date", "year", "quarter", "month", "month_name",
        "day", "day_of_week", "day_name", "is_weekend",
    ]]

    print(f"Generated {len(df)} date rows ({START_DATE} to {END_DATE})")

    out_path = "/opt/airflow/data/_tmp_dim_date.parquet"
    df.to_parquet(out_path, index=False)
    context["ti"].xcom_push(key="path", value=out_path)
    context["ti"].xcom_push(key="row_count", value=len(df))


def load_date_dimension(**context):
    """Load into dim_date using staging + upsert on date_key."""
    path = context["ti"].xcom_pull(task_ids="generate", key="path")
    df = pd.read_parquet(path)

    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        df.to_sql("stg_dim_date", conn, if_exists="replace", index=False)
        print(f"Staged {len(df)} rows")

        conn.exec_driver_sql(f"""
            INSERT INTO {TARGET_TABLE} (
                date_key, full_date, year, quarter, month, month_name,
                day, day_of_week, day_name, is_weekend
            )
            SELECT
                date_key, full_date, year, quarter, month, month_name,
                day, day_of_week, day_name, is_weekend
            FROM stg_dim_date
            ON CONFLICT (date_key) DO NOTHING;
        """)

        count = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TARGET_TABLE}").scalar()
        print(f"{TARGET_TABLE} now contains {count} rows")


with DAG(
    dag_id="load_dim_date",
    description="Generate and load the date dimension",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "dimension"],
) as dag:

    generate = PythonOperator(
        task_id="generate",
        python_callable=generate_date_dimension,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_date_dimension,
    )

    generate >> load
