"""
Load Synthea conditions.csv into fact_condition.
Notable twist: STOP can be null (ongoing condition) -> derive is_active flag.
"""
from datetime import datetime, timedelta
import os

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator

CONDITIONS_CSV = "/opt/airflow/data/synthea/conditions.csv"
HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]
STAGING_TABLE = "stg_conditions"
TARGET_TABLE = "fact_condition"

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_conditions(**context):
    df = pd.read_csv(CONDITIONS_CSV)
    df.columns = [c.lower() for c in df.columns]
    print(f"Extracted {len(df)} rows")
    print(f"Columns: {list(df.columns)}")

    path = "/opt/airflow/data/_tmp_conditions.parquet"
    df.to_parquet(path, index=False)
    context["ti"].xcom_push(key="path", value=path)


def transform_conditions(**context):
    path = context["ti"].xcom_pull(task_ids="extract", key="path")
    df = pd.read_parquet(path)

    start = pd.to_datetime(df["start"], errors="coerce", utc=True)
    stop  = pd.to_datetime(df["stop"],  errors="coerce", utc=True)

    out = pd.DataFrame({
        "patient_id":       df["patient"],
        "encounter_id":     df.get("encounter"),
        "start_date_key":   start.dt.strftime("%Y%m%d").astype("Int64"),
        "stop_date_key":    stop.dt.strftime("%Y%m%d").astype("Int64"),
        "condition_code":   df["code"].astype(str),
        "condition_desc":   df["description"],
        "is_active":        stop.isna(),
    })

    active_count = out["is_active"].sum()
    print(f"{active_count} ongoing conditions, {len(out) - active_count} resolved")

    before = len(out)
    out = out.dropna(subset=["patient_id", "start_date_key", "condition_code"])
    print(f"Dropped {before - len(out)} rows missing key fields")

    out_path = "/opt/airflow/data/_tmp_conditions_transformed.parquet"
    out.to_parquet(out_path, index=False)
    context["ti"].xcom_push(key="path", value=out_path)


def load_conditions(**context):
    """
    Conditions have no natural unique key in Synthea, so we append rather than
    upsert. To stay idempotent, we wipe the target table first.
    """
    path = context["ti"].xcom_pull(task_ids="transform", key="path")
    df = pd.read_parquet(path)

    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        df.to_sql(STAGING_TABLE, conn, if_exists="replace", index=False)
        print(f"Staged {len(df)} rows")

        orphans = conn.exec_driver_sql(f"""
            SELECT COUNT(*) FROM {STAGING_TABLE} s
            LEFT JOIN dim_patient p ON p.patient_id = s.patient_id
            WHERE p.patient_key IS NULL;
        """).scalar()
        if orphans:
            print(f"WARNING: {orphans} condition rows have no matching patient")

        # Truncate + reload for idempotency (simpler than maintaining a hash key)
        conn.exec_driver_sql(f"TRUNCATE TABLE {TARGET_TABLE} RESTART IDENTITY;")
        conn.exec_driver_sql(f"""
            INSERT INTO {TARGET_TABLE} (
                patient_key, encounter_id, start_date_key, stop_date_key,
                condition_code, condition_desc, is_active
            )
            SELECT
                p.patient_key,
                s.encounter_id,
                s.start_date_key,
                s.stop_date_key,
                s.condition_code,
                s.condition_desc,
                s.is_active
            FROM {STAGING_TABLE} s
            INNER JOIN dim_patient p ON p.patient_id = s.patient_id;
        """)

        count = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TARGET_TABLE}").scalar()
        print(f"{TARGET_TABLE} now contains {count} rows")


with DAG(
    dag_id="load_conditions",
    description="Load Synthea conditions.csv into fact_condition",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "fact"],
) as dag:

    extract = PythonOperator(task_id="extract",   python_callable=extract_conditions)
    transform = PythonOperator(task_id="transform", python_callable=transform_conditions)
    load = PythonOperator(task_id="load",      python_callable=load_conditions)

    extract >> transform >> load
