-- =====================================================
-- Healthcare Data Warehouse - Star Schema
-- =====================================================

-- ---------- DIMENSION TABLES ----------

CREATE TABLE IF NOT EXISTS dim_patient (
    patient_key     SERIAL PRIMARY KEY,
    patient_id      VARCHAR(64) UNIQUE NOT NULL,  -- Synthea UUID
    birthdate       DATE,
    deathdate       DATE,
    gender          VARCHAR(10),
    race            VARCHAR(50),
    ethnicity       VARCHAR(50),
    marital_status  VARCHAR(10),
    city            VARCHAR(100),
    state           VARCHAR(50),
    county          VARCHAR(100),
    zip             VARCHAR(20),
    age_years       INTEGER,
    is_deceased     BOOLEAN DEFAULT FALSE,
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INTEGER PRIMARY KEY,           -- YYYYMMDD as integer
    full_date       DATE UNIQUE NOT NULL,
    year            INTEGER,
    quarter         INTEGER,
    month           INTEGER,
    month_name      VARCHAR(15),
    day             INTEGER,
    day_of_week     INTEGER,
    day_name        VARCHAR(15),
    is_weekend      BOOLEAN
);

-- ---------- FACT TABLES ----------

CREATE TABLE IF NOT EXISTS fact_encounter (
    encounter_key       SERIAL PRIMARY KEY,
    encounter_id        VARCHAR(64) UNIQUE NOT NULL,
    patient_key         INTEGER REFERENCES dim_patient(patient_key),
    start_date_key      INTEGER REFERENCES dim_date(date_key),
    stop_date_key       INTEGER REFERENCES dim_date(date_key),
    encounter_class     VARCHAR(50),
    encounter_code      VARCHAR(50),
    encounter_desc      VARCHAR(255),
    base_cost           NUMERIC(12,2),
    total_claim_cost    NUMERIC(12,2),
    payer_coverage      NUMERIC(12,2),
    reason_code         VARCHAR(50),
    reason_desc         VARCHAR(255),
    duration_minutes    INTEGER,
    loaded_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_condition (
    condition_key       SERIAL PRIMARY KEY,
    patient_key         INTEGER REFERENCES dim_patient(patient_key),
    encounter_id        VARCHAR(64),
    start_date_key      INTEGER REFERENCES dim_date(date_key),
    stop_date_key       INTEGER REFERENCES dim_date(date_key),
    condition_code      VARCHAR(50),
    condition_desc      VARCHAR(255),
    is_active           BOOLEAN,
    loaded_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_medication (
    medication_key      SERIAL PRIMARY KEY,
    patient_key         INTEGER REFERENCES dim_patient(patient_key),
    encounter_id        VARCHAR(64),
    start_date_key      INTEGER REFERENCES dim_date(date_key),
    stop_date_key       INTEGER REFERENCES dim_date(date_key),
    medication_code     VARCHAR(50),
    medication_desc     VARCHAR(255),
    base_cost           NUMERIC(12,2),
    total_cost          NUMERIC(12,2),
    dispenses           INTEGER,
    reason_code         VARCHAR(50),
    reason_desc         VARCHAR(255),
    loaded_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_procedure (
    procedure_key       SERIAL PRIMARY KEY,
    patient_key         INTEGER REFERENCES dim_patient(patient_key),
    encounter_id        VARCHAR(64),
    date_key            INTEGER REFERENCES dim_date(date_key),
    procedure_code      VARCHAR(50),
    procedure_desc      VARCHAR(255),
    base_cost           NUMERIC(12,2),
    reason_code         VARCHAR(50),
    reason_desc         VARCHAR(255),
    loaded_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
