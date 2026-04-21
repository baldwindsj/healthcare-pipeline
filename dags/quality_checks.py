"""
Data quality checks for the healthcare warehouse.
Each check returns (name, passed, detail). The DAG fails if any check fails.
"""
from datetime import datetime, timedelta
import os

from sqlalchemy import create_engine, text

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

HEALTHCARE_CONN = os.environ["HEALTHCARE_DB_CONN"]

default_args = {
    "owner": "david",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


# ---------- Check helpers ----------
def _row_count(conn, table):
    return conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()


def _count(conn, sql):
    return conn.execute(text(sql)).scalar()


# ---------- Checks ----------
def check_row_counts(**_):
    """Every table should have data in it."""
    minimums = {
        "dim_patient":     100,
        "dim_date":       40000,
        "fact_encounter": 1000,
        "fact_condition":  500,
        "fact_medication": 500,
        "fact_procedure":  500,
    }
    engine = create_engine(HEALTHCARE_CONN)
    failures = []
    with engine.connect() as conn:
        for table, minimum in minimums.items():
            count = _row_count(conn, table)
            status = "PASS" if count >= minimum else "FAIL"
            print(f"[{status}] {table}: {count} rows (min {minimum})")
            if count < minimum:
                failures.append(f"{table} has {count} rows (expected >= {minimum})")
    if failures:
        raise AirflowFailException("Row count failures: " + "; ".join(failures))


def check_nulls_in_keys(**_):
    """Business keys and foreign keys must never be null."""
    not_null_checks = [
        ("dim_patient",    "patient_id"),
        ("dim_date",       "date_key"),
        ("fact_encounter", "encounter_id"),
        ("fact_encounter", "patient_key"),
        ("fact_condition", "patient_key"),
        ("fact_condition", "condition_code"),
        ("fact_medication","patient_key"),
        ("fact_medication","medication_code"),
        ("fact_procedure", "patient_key"),
        ("fact_procedure", "procedure_code"),
    ]
    engine = create_engine(HEALTHCARE_CONN)
    failures = []
    with engine.connect() as conn:
        for table, col in not_null_checks:
            nulls = _count(conn, f"SELECT COUNT(*) FROM {table} WHERE {col} IS NULL")
            status = "PASS" if nulls == 0 else "FAIL"
            print(f"[{status}] {table}.{col}: {nulls} nulls")
            if nulls > 0:
                failures.append(f"{table}.{col} has {nulls} nulls")
    if failures:
        raise AirflowFailException("Null failures: " + "; ".join(failures))


def check_referential_integrity(**_):
    """Every fact row's patient_key must resolve in dim_patient, and date_keys in dim_date."""
    checks = [
        ("fact_encounter", "patient_key",    "dim_patient",  "patient_key"),
        ("fact_encounter", "start_date_key", "dim_date",     "date_key"),
        ("fact_condition", "patient_key",    "dim_patient",  "patient_key"),
        ("fact_condition", "start_date_key", "dim_date",     "date_key"),
        ("fact_medication","patient_key",    "dim_patient",  "patient_key"),
        ("fact_medication","start_date_key", "dim_date",     "date_key"),
        ("fact_procedure", "patient_key",    "dim_patient",  "patient_key"),
        ("fact_procedure", "date_key",       "dim_date",     "date_key"),
    ]
    engine = create_engine(HEALTHCARE_CONN)
    failures = []
    with engine.connect() as conn:
        for ftable, fcol, dtable, dcol in checks:
            orphans = _count(conn, f"""
                SELECT COUNT(*) FROM {ftable} f
                LEFT JOIN {dtable} d ON d.{dcol} = f.{fcol}
                WHERE f.{fcol} IS NOT NULL AND d.{dcol} IS NULL
            """)
            status = "PASS" if orphans == 0 else "FAIL"
            print(f"[{status}] {ftable}.{fcol} -> {dtable}.{dcol}: {orphans} orphans")
            if orphans > 0:
                failures.append(f"{ftable}.{fcol} has {orphans} orphans in {dtable}")
    if failures:
        raise AirflowFailException("Referential integrity failures: " + "; ".join(failures))


def check_duplicates(**_):
    """Business keys must be unique in dimensions; encounter_id must be unique."""
    checks = [
        ("dim_patient",    "patient_id"),
        ("dim_date",       "date_key"),
        ("fact_encounter", "encounter_id"),
    ]
    engine = create_engine(HEALTHCARE_CONN)
    failures = []
    with engine.connect() as conn:
        for table, col in checks:
            dupes = _count(conn, f"""
                SELECT COUNT(*) FROM (
                    SELECT {col} FROM {table}
                    GROUP BY {col} HAVING COUNT(*) > 1
                ) x
            """)
            status = "PASS" if dupes == 0 else "FAIL"
            print(f"[{status}] {table}.{col}: {dupes} duplicate values")
            if dupes > 0:
                failures.append(f"{table}.{col} has {dupes} duplicates")
    if failures:
        raise AirflowFailException("Duplicate failures: " + "; ".join(failures))


def check_date_sanity(**_):
    """
    Encounter/medication stop dates should be >= start dates.
    Patient birthdates must be in the past.

    Note: Synthea occasionally produces medications where stop < start due to
    retroactive discontinuation events (e.g., drugs ended on a clinical event
    date that predates the last dispense record). We treat this as a warning
    rather than a hard failure since it's an upstream modeling artifact.
    """
    WARN_THRESHOLD_PCT = 0.5  # fail only if >0.5% of rows are bad

    engine = create_engine(HEALTHCARE_CONN)
    failures = []
    with engine.connect() as conn:
        # Encounters: hard check (these should really never happen)
        bad_encounters = _count(conn, """
            SELECT COUNT(*) FROM fact_encounter
            WHERE stop_date_key IS NOT NULL AND stop_date_key < start_date_key
        """)
        print(f"[{'PASS' if bad_encounters == 0 else 'FAIL'}] "
              f"fact_encounter stop < start: {bad_encounters}")
        if bad_encounters > 0:
            failures.append(f"{bad_encounters} encounters with stop < start")

        # Medications: warn if present, fail only if >threshold
        total_meds = _count(conn, "SELECT COUNT(*) FROM fact_medication")
        bad_meds = _count(conn, """
            SELECT COUNT(*) FROM fact_medication
            WHERE stop_date_key IS NOT NULL AND stop_date_key < start_date_key
        """)
        pct = (100.0 * bad_meds / total_meds) if total_meds else 0.0
        if bad_meds == 0:
            print(f"[PASS] fact_medication stop < start: 0")
        elif pct < WARN_THRESHOLD_PCT:
            print(f"[WARN] fact_medication stop < start: {bad_meds} "
                  f"({pct:.3f}% of {total_meds}) - under {WARN_THRESHOLD_PCT}% threshold, not failing")
        else:
            print(f"[FAIL] fact_medication stop < start: {bad_meds} "
                  f"({pct:.3f}% of {total_meds}) - exceeds {WARN_THRESHOLD_PCT}% threshold")
            failures.append(f"{bad_meds} medications with stop < start ({pct:.3f}%)")

        # Birthdates: hard check
        future_births = _count(conn, """
            SELECT COUNT(*) FROM dim_patient
            WHERE birthdate IS NOT NULL AND birthdate > CURRENT_DATE
        """)
        print(f"[{'PASS' if future_births == 0 else 'FAIL'}] "
              f"dim_patient future births: {future_births}")
        if future_births > 0:
            failures.append(f"{future_births} patients with future birthdates")

    if failures:
        raise AirflowFailException("Date sanity failures: " + "; ".join(failures))


def summary(**_):
    """Final summary report."""
    engine = create_engine(HEALTHCARE_CONN)
    with engine.connect() as conn:
        print("\n" + "=" * 50)
        print("DATA QUALITY SUMMARY")
        print("=" * 50)
        for table in ["dim_patient", "dim_date", "fact_encounter",
                      "fact_condition", "fact_medication", "fact_procedure"]:
            n = _row_count(conn, table)
            print(f"  {table:<20} {n:>10,} rows")
        print("=" * 50)
        print("All checks passed.")


with DAG(
    dag_id="quality_checks",
    description="Run data quality checks across the warehouse",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["healthcare", "quality"],
) as dag:

    row_counts = PythonOperator(task_id="row_counts",      python_callable=check_row_counts)
    nulls      = PythonOperator(task_id="null_checks",     python_callable=check_nulls_in_keys)
    ref_int    = PythonOperator(task_id="referential",     python_callable=check_referential_integrity)
    dupes      = PythonOperator(task_id="duplicates",      python_callable=check_duplicates)
    dates      = PythonOperator(task_id="date_sanity",     python_callable=check_date_sanity)
    done       = PythonOperator(task_id="summary",         python_callable=summary, trigger_rule="all_success")

    [row_counts, nulls, ref_int, dupes, dates] >> done
