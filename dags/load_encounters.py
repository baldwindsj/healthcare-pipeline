"""
Load Synthea encounters.csv into fact_encounter.
Demonstrates dimension key lookups — the core of star schema loading.
"""
from datetime import datetime, timedelta
import os

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator

ENCOUNTERS_CSV = "/opt/airflow/data/synthea/encounters.csv"
HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]
STAGING_TABLE = "stg_encounters"
TARGET_TABLE = "fact_encounter"

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_encounters(**context):
    df = pd.read_csv(ENCOUNTERS_CSV)
    df.columns = [c.lower() for c in df.columns]
    print(f"Extracted {len(df)} rows")
    print(f"Columns: {list(df.columns)}")

    path = "/opt/airflow/data/_tmp_encounters.parquet"
    df.to_parquet(path, index=False)
    context["ti"].xcom_push(key="path", value=path)
    context["ti"].xcom_push(key="row_count", value=len(df))


def transform_encounters(**context):
    path = context["ti"].xcom_pull(task_ids="extract", key="path")
    df = pd.read_parquet(path)

    # Parse datetimes (Synthea uses ISO 8601 with timezone)
    start = pd.to_datetime(df["start"], errors="coerce", utc=True)
    stop  = pd.to_datetime(df["stop"],  errors="coerce", utc=True)

    out = pd.DataFrame({
        "encounter_id":       df["id"],
        "patient_id":         df["patient"],       # will be resolved to patient_key in load
        "start_date_key":     start.dt.strftime("%Y%m%d").astype("Int64"),
        "stop_date_key":      stop.dt.strftime("%Y%m%d").astype("Int64"),
        "encounter_class":    df.get("encounterclass"),
        "encounter_code":     df.get("code").astype(str) if "code" in df.columns else None,
        "encounter_desc":     df.get("description"),
        "base_cost":          pd.to_numeric(df.get("base_encounter_cost"), errors="coerce"),
        "total_claim_cost":   pd.to_numeric(df.get("total_claim_cost"), errors="coerce"),
        "payer_coverage":     pd.to_numeric(df.get("payer_coverage"), errors="coerce"),
        "reason_code":        df.get("reasoncode").astype(str) if "reasoncode" in df.columns else None,
        "reason_desc":        df.get("reasondescription"),
        "duration_minutes":   ((stop - start).dt.total_seconds() / 60).round().astype("Int64"),
    })

    before = len(out)
    out = out.dropna(subset=["encounter_id", "patient_id"])
    print(f"Dropped {before - len(out)} rows missing encounter_id or patient_id")

    out_path = "/opt/airflow/data/_tmp_encounters_transformed.parquet"
    out.to_parquet(out_path, index=False)
    context["ti"].xcom_push(key="path", value=out_path)
    print(f"Transformed {len(out)} rows")


def load_encounters(**context):
    """
    Staging + dimension-key lookup + upsert.
    This is the canonical fact-table load pattern.
    """
    path = context["ti"].xcom_pull(task_ids="transform", key="path")
    df = pd.read_parquet(path)

    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        df.to_sql(STAGING_TABLE, conn, if_exists="replace", index=False)
        print(f"Staged {len(df)} rows to {STAGING_TABLE}")

        # Check for orphan patient_ids before loading (good data-quality habit)
        orphans = conn.exec_driver_sql(f"""
            SELECT COUNT(*) FROM {STAGING_TABLE} s
            LEFT JOIN dim_patient p ON p.patient_id = s.patient_id
            WHERE p.patient_key IS NULL;
        """).scalar()
        if orphans:
            print(f"WARNING: {orphans} encounters have no matching patient in dim_patient")

        # The real work: JOIN staging -> dim_patient to resolve patient_key
        conn.exec_driver_sql(f"""
            INSERT INTO {TARGET_TABLE} (
                encounter_id, patient_key, start_date_key, stop_date_key,
                encounter_class, encounter_code, encounter_desc,
                base_cost, total_claim_cost, payer_coverage,
                reason_code, reason_desc, duration_minutes
            )
            SELECT
                s.encounter_id,
                p.patient_key,
                s.start_date_key,
                s.stop_date_key,
                s.encounter_class,
                s.encounter_code,
                s.encounter_desc,
                s.base_cost,
                s.total_claim_cost,
                s.payer_coverage,
                s.reason_code,
                s.reason_desc,
                s.duration_minutes
            FROM {STAGING_TABLE} s
            INNER JOIN dim_patient p ON p.patient_id = s.patient_id
            ON CONFLICT (encounter_id) DO UPDATE SET
                patient_key      = EXCLUDED.patient_key,
                start_date_key   = EXCLUDED.start_date_key,
                stop_date_key    = EXCLUDED.stop_date_key,
                encounter_class  = EXCLUDED.encounter_class,
                encounter_code   = EXCLUDED.encounter_code,
                encounter_desc   = EXCLUDED.encounter_desc,
                base_cost        = EXCLUDED.base_cost,
                total_claim_cost = EXCLUDED.total_claim_cost,
                payer_coverage   = EXCLUDED.payer_coverage,
                reason_code      = EXCLUDED.reason_code,
                reason_desc      = EXCLUDED.reason_desc,
                duration_minutes = EXCLUDED.duration_minutes,
                loaded_at        = CURRENT_TIMESTAMP;
        """)

        count = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TARGET_TABLE}").scalar()
        print(f"{TARGET_TABLE} now contains {count} rows")


with DAG(
    dag_id="load_encounters",
    description="Load Synthea encounters.csv into fact_encounter",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "fact"],
) as dag:

    extract = PythonOperator(task_id="extract",   python_callable=extract_encounters)
    transform = PythonOperator(task_id="transform", python_callable=transform_encounters)
    load = PythonOperator(task_id="load",      python_callable=load_encounters)

    extract >> transform >> load
