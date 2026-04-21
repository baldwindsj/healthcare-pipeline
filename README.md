# Healthcare Data Pipeline

> An end-to-end ETL pipeline that transforms synthetic patient records into a dashboard-ready data warehouse — using only free, open-source tooling on a laptop.

![Status](https://img.shields.io/badge/status-complete-success)
![Airflow](https://img.shields.io/badge/Airflow-2.10.0-017CEE?logo=apache-airflow&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-required-2496ED?logo=docker&logoColor=white)
![Metabase](https://img.shields.io/badge/Metabase-dashboards-509EE3?logo=metabase&logoColor=white)

![Dashboard](docs/dashboard.png)

---

## What this project does

Hospital records systems are built for **transactional** work — log this visit, update this chart, record this prescription. They are not designed for **analytical** questions: how does medication spend vary across age brackets? Which diagnoses are most common? How has encounter volume trended over a decade?

This project bridges the gap. It ingests [Synthea](https://synthea.mitre.org/) — a synthetic patient data generator maintained by The MITRE Corporation — through an orchestrated ETL pipeline, populates a dimensionally modeled data warehouse, validates it with automated quality checks, and surfaces the results through an interactive Metabase dashboard. Every component runs locally in Docker containers.

**Built as a portfolio project by a computer science undergraduate, designed to demonstrate real-world data engineering patterns at laptop scale.**

---

## Architecture

```
┌──────────────┐      ┌─────────────┐      ┌────────────────────┐      ┌───────────┐
│ Synthea CSVs │ ───▶ │   Airflow   │ ───▶ │ Healthcare Postgres│ ───▶ │  Metabase │
│  (16 files)  │      │  scheduler  │      │   (star schema)    │      │ dashboard │
└──────────────┘      └─────────────┘      └────────────────────┘      └───────────┘
                             │
                             ▼
                      ┌─────────────┐
                      │  Airflow    │
                      │  metadata   │
                      │  Postgres   │
                      └─────────────┘
```

Five Docker containers, managed by a single `docker-compose.yml`:

| Container | Role |
|-----------|------|
| `postgres-airflow` | Airflow's internal metadata store (DAG runs, task state) |
| `postgres-healthcare` | The analytical warehouse — dimensions, facts, and mart tables |
| `airflow-webserver` | Airflow UI at `localhost:8080` |
| `airflow-scheduler` | Parses DAGs and dispatches task instances |
| `metabase` | Dashboard layer at `localhost:3000` |

**Why two separate Postgres instances?** Keeping Airflow's metadata isolated from the analytical warehouse means a heavy analytical query can never stall the orchestrator, and an ETL failure can never corrupt Airflow's state. This is a standard production pattern preserved even at single-laptop scale.

---

## Tech stack

| Component | Version | Purpose |
|-----------|---------|---------|
| Apache Airflow | 2.10.0 | Workflow orchestration (Python-based DAGs, LocalExecutor) |
| PostgreSQL | 15 | Warehouse storage and Airflow metadata |
| Docker Desktop | — | Containerization, running under WSL2 on Windows |
| Metabase | v0.51.4 | Point-and-click dashboard tool |
| pandas | latest | In-memory CSV parsing and transformation |
| SQLAlchemy | latest | Python ↔ Postgres interface |
| Python | 3.11 | Task implementation language |

---

## Quick start

**Prerequisites:** Docker Desktop installed, WSL2 enabled (on Windows).

```bash
# 1. Clone the repository
git clone https://github.com/baldwindsj/healthcare-pipeline.git
cd healthcare-pipeline

# 2. Download the Synthea dataset (if not included)
# Place the 16 CSV files in data/synthea/
#   - patients.csv, encounters.csv, conditions.csv, medications.csv,
#     procedures.csv, and 11 other Synthea outputs
# See https://synthea.mitre.org/downloads

# 3. Launch the stack
docker-compose up -d

# 4. Wait ~60 seconds for all services to come up, then verify
docker-compose ps

# 5. Run the pipelines
#    → Airflow UI: http://localhost:8080 (admin / admin)
#    → Trigger DAGs in this order: load_dim_date, load_patients, then all others

# 6. View the dashboard
#    → Metabase: http://localhost:3000
```

**When you're done working:**
```bash
docker-compose stop    # pauses containers; data persists in named volumes
```

**To bring it back up later:**
```bash
docker-compose start
```

---

## Project structure

```
healthcare-pipeline/
├── docker-compose.yml        # Container orchestration
├── .env                      # Credentials (not committed)
├── .gitignore
│
├── dags/                     # Airflow DAG definitions (Python)
│   ├── load_patients.py      # Loads dim_patient
│   ├── load_dim_date.py      # Populates dim_date (programmatically generated)
│   ├── load_encounters.py    # Loads fact_encounter
│   ├── load_conditions.py    # Loads fact_condition
│   ├── load_medications.py   # Loads fact_medication
│   ├── load_procedures.py    # Loads fact_procedure
│   ├── quality_checks.py     # Data validation DAG
│   └── analytics_summary.py  # Builds mart tables for dashboards
│
├── sql/                      # Schema definitions
│   ├── 01_schema.sql         # Star schema DDL
│   └── 02_indexes.sql        # Performance indexes
│
├── data/
│   └── synthea/              # Source CSVs (mounted read-only into Airflow)
│
├── logs/                     # Airflow task logs (generated at runtime)
├── scripts/                  # Utility scripts
└── docs/                     # Screenshots and additional documentation
```

---

## The data model

The warehouse follows Ralph Kimball's star schema pattern — central fact tables record events, and surrounding dimension tables describe the entities involved.

### Dimension tables

| Table | Rows | Grain |
|-------|------|-------|
| `dim_patient` | ~1,200 | One row per patient (demographics, age, location) |
| `dim_date` | 49,674 | One row per calendar day from 1900-01-01 to 2035-12-31 |

### Fact tables

| Table | Rows | Grain |
|-------|------|-------|
| `fact_encounter` | 53,346 | One row per patient visit |
| `fact_condition` | 8,376 | One row per diagnosis |
| `fact_medication` | ~40,500 | One row per prescription |
| `fact_procedure` | ~49,300 | One row per procedure |

### Mart tables (pre-aggregated for dashboards)

| Table | Rows | Purpose |
|-------|------|---------|
| `mart_condition_prevalence` | ~150 | Top conditions with acute/chronic split |
| `mart_medication_spend_by_age` | 4 | Prescription spend bucketed by age bracket |
| `mart_encounters_by_year` | ~130 | Encounter volume and cost by year and type |

**Two design choices drove query performance:**

1. **Integer surrogate keys** replace Synthea's UUID business keys as the primary JOIN columns. Integer joins outperform UUID string joins by roughly an order of magnitude, without discarding the original identifiers.
2. **Fifteen explicit indexes** on fact-table foreign keys ensure analytical queries stay fast. PostgreSQL does not automatically index the referencing side of a foreign-key relationship — a gotcha that punishes naive schemas.

---

## The pipelines

Each ETL DAG follows the same three-task pattern: **extract** → **transform** → **load**. Splitting the work across separate Airflow tasks gives independent retries, per-task logs, and inspectable intermediate files (Parquet, written to a shared volume between tasks).

### Ingestion DAGs

| DAG | Source | Target | Notes |
|-----|--------|--------|-------|
| `load_dim_date` | (generated) | `dim_date` | Programmatically generates every calendar day |
| `load_patients` | `patients.csv` | `dim_patient` | Derives `age_years` and `is_deceased` |
| `load_encounters` | `encounters.csv` | `fact_encounter` | Resolves `patient_key` via JOIN on `dim_patient` |
| `load_conditions` | `conditions.csv` | `fact_condition` | Derives `is_active` from presence of stop date |
| `load_medications` | `medications.csv` | `fact_medication` | Preserves cost, dispense count, reason codes |
| `load_procedures` | `procedures.csv` | `fact_procedure` | Single-date events, simpler than encounters |

**All ingestion DAGs are idempotent.** Running them twice produces the same warehouse state as running them once — either via `INSERT ... ON CONFLICT DO UPDATE` (upsert) for tables with natural keys, or via `TRUNCATE + reload` for tables without.

### Analytical DAGs

| DAG | Purpose |
|-----|---------|
| `quality_checks` | Runs five validation categories in parallel; fails the pipeline if any check fails |
| `analytics_summary` | Rebuilds the three mart tables from fact data |

---

## Data quality framework

The `quality_checks` DAG runs five categories of validation in parallel, with a summary task that only succeeds if every check passes:

| Check | What it verifies |
|-------|------------------|
| **Row counts** | Every table contains at least a minimum plausible number of rows |
| **Null checks** | Business keys and foreign keys are never null |
| **Referential integrity** | Every surrogate key in a fact table resolves to an existing dimension row |
| **Uniqueness** | Business keys in dimensions are unique; no duplicate encounter IDs |
| **Date sanity** | Stop dates are on or after start dates; no future birthdates |

### Graduated severity

On the first run of the quality DAG, the medication date-sanity check failed on 5 rows out of ~40,000 — a 0.012% anomaly rate. Investigation revealed that these weren't pipeline bugs but artifacts of Synthea's simulation (retroactive medication discontinuation following a clinical event). Rather than silently filter them out, the check was converted from a binary pass/fail to a **graduated threshold**: anomalies under 0.5% emit a warning but permit the pipeline to continue; anomalies above that threshold halt the pipeline.

The 0.5% threshold provides 25× headroom over the known baseline — enough margin for real regressions to stand out, while tolerating the documented source-data quirk. This mirrors the design pattern used by commercial data-quality tools like Great Expectations and Monte Carlo.

---

## Sample findings

The warehouse surfaces several clinically meaningful patterns from the synthetic cohort.

### Medication spend scales geometrically with age

| Age bracket | Patients | Prescriptions | Total spend | Per patient |
|-------------|----------|--------------|-------------|-------------|
| Under 18 | 142 | 868 | $1,592,548 | $11,215 |
| 18–39 | 310 | 3,522 | $11,804,335 | $38,079 |
| 40–64 | 380 | 13,371 | $29,376,144 | $77,306 |
| 65+ | 275 | 25,228 | $57,333,393 | **$208,485** |

Per-patient pharmaceutical spending roughly doubles between successive age brackets, culminating in a nearly **19× gap** between the youngest and oldest cohorts. The pattern reflects real U.S. healthcare economics: polypharmacy in the elderly, longer observation windows, and the prevalence of chronic conditions requiring lifelong medication.

### The `is_active` flag separates acute from chronic

Viral sinusitis and pharyngitis show under 1% still active — consistent with acute infections that resolve. Obesity, prediabetes, hypertension, and hyperlipidemia show 100% still active — consistent with chronic conditions that never resolve. The derived `is_active` column functions as a clinically valid acute/chronic classifier with no additional logic.

### Synthea's flat encounter cost model

Ambulatory, wellness, outpatient, urgent-care, and emergency encounters all show an identical $129.16 average cost. Only inpatient stays show meaningful variation (dependent on length of stay). This is a property of the Synthea generator, not a pipeline bug — worth documenting as a constraint on the cost-oriented analyses this synthetic data can credibly support.

---

## Obstacles encountered and resolved

Eight non-trivial obstacles shaped development. Each is summarized below; a full symptom/diagnosis/resolution writeup lives in the accompanying technical report.

| Category | Issue | Fix |
|----------|-------|-----|
| Container | WSL2 Python dependency conflicts installing Airflow natively | Switched to the official Airflow Docker image |
| Container | Airflow init exited with `KeyError: uid not found: 1000` | Set `AIRFLOW_UID=50000`, chown'd mounted folders |
| Setup | CSVs were in `data/csv/` not `data/synthea/` | Located with `find`, updated copy command |
| Data | Uniform $129.16 across encounter classes | Confirmed as Synthea flat pricing model |
| Data | 5 medication rows with stop before start (0.012%) | Synthea artifact; converted to 0.5% threshold |
| UI / Tools | Empty Airflow UI after container restart | Cleared site data + service worker; reopened tab |
| UI / Tools | Metabase chart rendered as one series with fractional year ticks | Disabled column binning; added series breakout |
| Setup | `git commit` failed: empty ident name | Configured `git user.name` and `user.email` globally |

**Each obstacle was a recalibration between the plan and reality.** Clustering by category reveals patterns worth internalizing for future projects: container boundaries require trusting the image; source data behaves better when verified than when filtered; BI tools each have their own idioms that reward learning rather than workarounds.

---

## What's next

- **Cover the remaining Synthea files.** Immunizations, observations, providers, allergies — each a new fact or dimension following the established pattern
- **Slowly-changing dimensions.** Type-2 SCD for `dim_patient` so changes to address or marital status are retained historically rather than overwritten
- **Incremental loads.** Replace truncate-and-reload with hash-based surrogate keys for tables without natural keys
- **dbt transformation layer.** Move transformation logic out of Python callables and into dbt's model/test/docs framework
- **Cloud deployment.** Migrate the stack to a small VM and expose Metabase publicly (behind authentication) as a live portfolio demo
- **Statistical data profiling.** Distribution drift detection, cardinality monitoring, anomaly bounds — extending beyond the current null/ref/count checks

---

## Credits and attribution

- **Synthea** synthetic patient data © The MITRE Corporation. Generated with the open-source Synthea™ Patient Generator under Apache License 2.0. See [synthea.mitre.org](https://synthea.mitre.org/).
- **Apache Airflow** — Apache Software Foundation
- **PostgreSQL** — PostgreSQL Global Development Group
- **Metabase** — Metabase, Inc. (AGPL v3)
- **Docker Desktop** — Docker, Inc.

---

## Author

**David Baldwin** — Computer Science, Third Year
GitHub: [@baldwindsj](https://github.com/baldwindsj)

Project completed April 2026.
