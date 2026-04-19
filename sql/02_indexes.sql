-- =====================================================
-- Indexes for query performance
-- =====================================================

-- Patient lookups
CREATE INDEX IF NOT EXISTS idx_dim_patient_patient_id ON dim_patient(patient_id);
CREATE INDEX IF NOT EXISTS idx_dim_patient_gender     ON dim_patient(gender);
CREATE INDEX IF NOT EXISTS idx_dim_patient_state      ON dim_patient(state);

-- Date lookups
CREATE INDEX IF NOT EXISTS idx_dim_date_year          ON dim_date(year);
CREATE INDEX IF NOT EXISTS idx_dim_date_year_month    ON dim_date(year, month);

-- Fact table foreign keys (critical for star-schema JOIN performance)
CREATE INDEX IF NOT EXISTS idx_fact_enc_patient       ON fact_encounter(patient_key);
CREATE INDEX IF NOT EXISTS idx_fact_enc_start_date    ON fact_encounter(start_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_enc_class         ON fact_encounter(encounter_class);

CREATE INDEX IF NOT EXISTS idx_fact_cond_patient      ON fact_condition(patient_key);
CREATE INDEX IF NOT EXISTS idx_fact_cond_start_date   ON fact_condition(start_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_cond_code         ON fact_condition(condition_code);

CREATE INDEX IF NOT EXISTS idx_fact_med_patient       ON fact_medication(patient_key);
CREATE INDEX IF NOT EXISTS idx_fact_med_start_date    ON fact_medication(start_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_med_code          ON fact_medication(medication_code);

CREATE INDEX IF NOT EXISTS idx_fact_proc_patient      ON fact_procedure(patient_key);
CREATE INDEX IF NOT EXISTS idx_fact_proc_date         ON fact_procedure(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_proc_code         ON fact_procedure(procedure_code);
