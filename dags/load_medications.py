"""
Load Synthea medications.csv into fact_medication.
Like conditions, no natural unique key -> truncate + reload for idempotency.
"""
from datetime import datetime, timedelta
import os

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator

MEDICATIONS_CSV = "/opt/airflow/data/synthea/medications.csv"
HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]
STAGING_TABLE = "stg_medications"
TARGET_TABLE = "fact_medication"

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_medications(**context):
    df = pd.read_csv(MEDICATIONS_CSV)
    df.columns = [c.lower() for c in df.columns]
    print(f"Extracted {len(df)} rows")
    print(f"Columns: {list(df.columns)}")

    path = "/opt/airflow/data/_tmp_medications.parquet"
    df.to_parquet(path, index=False)
    context["ti"].xcom_push(key="path", value=path)


def transform_medications(**context):
    path = context["ti"].xcom_pull(task_ids="extract", key="path")
    df = pd.read_parquet(path)

    start = pd.to_datetime(df["start"], errors="coerce", utc=True)
    stop  = pd.to_datetime(df["stop"],  errors="coerce", utc=True)

    out = pd.DataFrame({
        "patient_id":       df["patient"],
        "encounter_id":     df.get("encounter"),
        "start_date_key":   start.dt.strftime("%Y%m%d").astype("Int64"),
        "stop_date_key":    stop.dt.strftime("%Y%m%d").astype("Int64"),
        "medication_code":  df["code"].astype(str),
        "medication_desc":  df["description"],
        "base_cost":        pd.to_numeric(df.get("base_cost"), errors="coerce"),
        "total_cost":       pd.to_numeric(df.get("totalcost"), errors="coerce"),
        "dispenses":        pd.to_numeric(df.get("dispenses"), errors="coerce").astype("Int64"),
        "reason_code":      df.get("reasoncode").astype(str) if "reasoncode" in df.columns else None,
        "reason_desc":      df.get("reasondescription"),
    })

    before = len(out)
    out = out.dropna(subset=["patient_id", "start_date_key", "medication_code"])
    print(f"Dropped {before - len(out)} rows missing key fields")

    out_path = "/opt/airflow/data/_tmp_medications_transformed.parquet"
    out.to_parquet(out_path, index=False)
    context["ti"].xcom_push(key="path", value=out_path)


def load_medications(**context):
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
            print(f"WARNING: {orphans} medication rows have no matching patient")

        conn.exec_driver_sql(f"TRUNCATE TABLE {TARGET_TABLE} RESTART IDENTITY;")
        conn.exec_driver_sql(f"""
            INSERT INTO {TARGET_TABLE} (
                patient_key, encounter_id, start_date_key, stop_date_key,
                medication_code, medication_desc, base_cost, total_cost,
                dispenses, reason_code, reason_desc
            )
            SELECT
                p.patient_key,
                s.encounter_id,
                s.start_date_key,
                s.stop_date_key,
                s.medication_code,
                s.medication_desc,
                s.base_cost,
                s.total_cost,
                s.dispenses,
                s.reason_code,
                s.reason_desc
            FROM {STAGING_TABLE} s
            INNER JOIN dim_patient p ON p.patient_id = s.patient_id;
        """)

        count = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TARGET_TABLE}").scalar()
        print(f"{TARGET_TABLE} now contains {count} rows")


with DAG(
    dag_id="load_medications",
    description="Load Synthea medications.csv into fact_medication",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "fact"],
) as dag:

    extract = PythonOperator(task_id="extract",   python_callable=extract_medications)
    transform = PythonOperator(task_id="transform", python_callable=transform_medications)
    load = PythonOperator(task_id="load",      python_callable=load_medications)

    extract >> transform >> load
