"""
Load Synthea patients.csv into dim_patient.
Pattern: Extract -> Transform -> Load, one task per step.
"""
from datetime import datetime, timedelta
import os

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.operators.python import PythonOperator

# ---------- Config ----------
PATIENTS_CSV = "/opt/airflow/data/synthea/patients.csv"
HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]
STAGING_TABLE = "stg_patients"
TARGET_TABLE = "dim_patient"

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# ---------- Task functions ----------
def extract_patients(**context):
    """Read the CSV into a DataFrame and push row count to XCom."""
    df = pd.read_csv(PATIENTS_CSV)
    print(f"Extracted {len(df)} rows from {PATIENTS_CSV}")
    print(f"Columns: {list(df.columns)}")
    # Save to a temp parquet so downstream tasks don't re-read the CSV
    tmp_path = "/opt/airflow/data/_tmp_patients.parquet"
    df.to_parquet(tmp_path, index=False)
    context["ti"].xcom_push(key="tmp_path", value=tmp_path)
    context["ti"].xcom_push(key="row_count", value=len(df))


def transform_patients(**context):
    """Clean, rename, and derive fields."""
    ti = context["ti"]
    tmp_path = ti.xcom_pull(task_ids="extract", key="tmp_path")
    df = pd.read_parquet(tmp_path)

    # Normalize column names to lowercase (Synthea uses mixed case)
    df.columns = [c.lower() for c in df.columns]

    # Map Synthea columns to our warehouse schema
    out = pd.DataFrame({
        "patient_id":     df["id"],
        "birthdate":      pd.to_datetime(df["birthdate"], errors="coerce").dt.date,
        "deathdate":      pd.to_datetime(df.get("deathdate"), errors="coerce").dt.date,
        "gender":         df["gender"].str.upper().str[0],  # M / F
        "race":           df.get("race"),
        "ethnicity":      df.get("ethnicity"),
        "marital_status": df.get("marital"),
        "city":           df.get("city"),
        "state":          df.get("state"),
        "county":         df.get("county"),
        "zip":            df.get("zip").astype(str) if "zip" in df.columns else None,
    })

    # Derived fields
    today = pd.Timestamp.today().normalize()
    birth_ts = pd.to_datetime(out["birthdate"])
    death_ts = pd.to_datetime(out["deathdate"])
    end_ts = death_ts.fillna(today)
    out["age_years"] = ((end_ts - birth_ts).dt.days // 365).astype("Int64")
    out["is_deceased"] = out["deathdate"].notna()

    # Drop rows missing the business key
    before = len(out)
    out = out.dropna(subset=["patient_id"])
    print(f"Dropped {before - len(out)} rows with null patient_id")

    transformed_path = "/opt/airflow/data/_tmp_patients_transformed.parquet"
    out.to_parquet(transformed_path, index=False)
    ti.xcom_push(key="transformed_path", value=transformed_path)
    ti.xcom_push(key="transformed_rows", value=len(out))
    print(f"Transformed {len(out)} rows")


def load_patients(**context):
    """Load into dim_patient using a staging table + upsert."""
    ti = context["ti"]
    transformed_path = ti.xcom_pull(task_ids="transform", key="transformed_path")
    df = pd.read_parquet(transformed_path)

    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        # Write to staging (drop + replace for idempotency)
        df.to_sql(STAGING_TABLE, conn, if_exists="replace", index=False)
        print(f"Loaded {len(df)} rows to {STAGING_TABLE}")

        # Upsert into dim_patient on patient_id
        conn.exec_driver_sql(f"""
            INSERT INTO {TARGET_TABLE} (
                patient_id, birthdate, deathdate, gender, race, ethnicity,
                marital_status, city, state, county, zip, age_years, is_deceased
            )
            SELECT
                patient_id, birthdate, deathdate, gender, race, ethnicity,
                marital_status, city, state, county, zip, age_years, is_deceased
            FROM {STAGING_TABLE}
            ON CONFLICT (patient_id) DO UPDATE SET
                birthdate      = EXCLUDED.birthdate,
                deathdate      = EXCLUDED.deathdate,
                gender         = EXCLUDED.gender,
                race           = EXCLUDED.race,
                ethnicity      = EXCLUDED.ethnicity,
                marital_status = EXCLUDED.marital_status,
                city           = EXCLUDED.city,
                state          = EXCLUDED.state,
                county         = EXCLUDED.county,
                zip            = EXCLUDED.zip,
                age_years      = EXCLUDED.age_years,
                is_deceased    = EXCLUDED.is_deceased,
                loaded_at      = CURRENT_TIMESTAMP;
        """)

        # Quick sanity check
        count = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TARGET_TABLE}").scalar()
        print(f"{TARGET_TABLE} now contains {count} rows")


# ---------- DAG definition ----------
with DAG(
    dag_id="load_patients",
    description="Load Synthea patients.csv into dim_patient",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,           # triggered manually
    catchup=False,
    tags=["healthcare", "dimension"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_patients,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_patients,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_patients,
    )

    extract >> transform >> load
