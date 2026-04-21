"""
Build summary/mart tables for dashboards and reports.
These are pre-aggregated, denormalized tables that BI tools query against.
Rebuilt from scratch each run (drop + create). Idempotent.
"""
from datetime import datetime, timedelta
import os

from sqlalchemy import create_engine, text

from airflow import DAG
from airflow.operators.python import PythonOperator

HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]

default_args = {
    "owner": "david",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def build_condition_prevalence(**_):
    sql = """
        DROP TABLE IF EXISTS mart_condition_prevalence;
        CREATE TABLE mart_condition_prevalence AS
        SELECT
            condition_desc,
            COUNT(*) AS occurrences,
            COUNT(DISTINCT patient_key) AS affected_patients,
            COUNT(*) FILTER (WHERE is_active) AS still_active,
            ROUND(
                100.0 * COUNT(*) FILTER (WHERE is_active) / NULLIF(COUNT(*), 0),
                2
            ) AS active_pct
        FROM fact_condition
        GROUP BY condition_desc
        ORDER BY occurrences DESC;

        CREATE INDEX idx_mart_cond_prev_desc ON mart_condition_prevalence(condition_desc);
    """
    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)
        count = conn.exec_driver_sql(
            "SELECT COUNT(*) FROM mart_condition_prevalence"
        ).scalar()
        print(f"mart_condition_prevalence: {count} rows")


def build_medication_spend_by_age(**_):
    sql = """
        DROP TABLE IF EXISTS mart_medication_spend_by_age;
        CREATE TABLE mart_medication_spend_by_age AS
        SELECT
            CASE
                WHEN p.age_years < 18 THEN 'Under 18'
                WHEN p.age_years < 40 THEN '18-39'
                WHEN p.age_years < 65 THEN '40-64'
                ELSE '65+'
            END AS age_bracket,
            CASE
                WHEN p.age_years < 18 THEN 1
                WHEN p.age_years < 40 THEN 2
                WHEN p.age_years < 65 THEN 3
                ELSE 4
            END AS sort_order,
            COUNT(DISTINCT p.patient_key) AS patients,
            COUNT(*) AS prescriptions,
            SUM(m.dispenses) AS total_dispenses,
            ROUND(SUM(m.total_cost)::numeric, 2) AS total_spend,
            ROUND(
                (SUM(m.total_cost) / NULLIF(COUNT(DISTINCT p.patient_key), 0))::numeric,
                2
            ) AS spend_per_patient
        FROM fact_medication m
        JOIN dim_patient p ON p.patient_key = m.patient_key
        GROUP BY age_bracket, sort_order
        ORDER BY sort_order;
    """
    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)
        count = conn.exec_driver_sql(
            "SELECT COUNT(*) FROM mart_medication_spend_by_age"
        ).scalar()
        print(f"mart_medication_spend_by_age: {count} rows")


def build_encounters_by_year(**_):
    sql = """
        DROP TABLE IF EXISTS mart_encounters_by_year;
        CREATE TABLE mart_encounters_by_year AS
        SELECT
            d.year,
            e.encounter_class,
            COUNT(*) AS encounters,
            COUNT(DISTINCT e.patient_key) AS unique_patients,
            ROUND(AVG(e.total_claim_cost)::numeric, 2) AS avg_claim_cost,
            ROUND(SUM(e.total_claim_cost)::numeric, 2) AS total_claim_cost,
            ROUND(SUM(e.payer_coverage)::numeric, 2) AS total_payer_coverage
        FROM fact_encounter e
        JOIN dim_date d ON d.date_key = e.start_date_key
        GROUP BY d.year, e.encounter_class
        ORDER BY d.year, e.encounter_class;

        CREATE INDEX idx_mart_enc_year_year ON mart_encounters_by_year(year);
    """
    engine = create_engine(HEALTHCARE_CONN)
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)
        count = conn.exec_driver_sql(
            "SELECT COUNT(*) FROM mart_encounters_by_year"
        ).scalar()
        print(f"mart_encounters_by_year: {count} rows")


def summary(**_):
    engine = create_engine(HEALTHCARE_CONN)
    with engine.connect() as conn:
        print("\n" + "=" * 50)
        print("ANALYTICS SUMMARY")
        print("=" * 50)
        for tbl in ["mart_condition_prevalence",
                    "mart_medication_spend_by_age",
                    "mart_encounters_by_year"]:
            n = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
            print(f"  {tbl:<35} {n:>6,} rows")
        print("=" * 50)


with DAG(
    dag_id="analytics_summary",
    description="Build pre-aggregated mart tables for dashboards",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "analytics"],
) as dag:

    conditions = PythonOperator(
        task_id="build_conditions",    python_callable=build_condition_prevalence
    )
    med_age = PythonOperator(
        task_id="build_med_age",       python_callable=build_medication_spend_by_age
    )
    enc_year = PythonOperator(
        task_id="build_encounters",    python_callable=build_encounters_by_year
    )
    done = PythonOperator(
        task_id="summary",             python_callable=summary,
        trigger_rule="all_success",
    )

    [conditions, med_age, enc_year] >> done
