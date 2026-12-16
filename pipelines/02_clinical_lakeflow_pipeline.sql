CREATE OR REFRESH STREAMING TABLE workspace.takeda_bronze.edc_dm_raw
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingestion_ts
FROM STREAM read_files(
  '/Volumes/workspace/takeda_bronze/raw_landing/edc/',
  format => 'csv',
  pathGlobFilter => 'demographics_dm.csv',
  header => true,
  inferSchema => true
);

CREATE OR REFRESH STREAMING TABLE workspace.takeda_bronze.central_lab_raw
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingestion_ts
FROM STREAM read_files(
  '/Volumes/workspace/takeda_bronze/raw_landing/central_lab/',
  format => 'parquet',
  pathGlobFilter => '*.parquet'
);

CREATE OR REFRESH STREAMING TABLE workspace.takeda_bronze.ecoa_diaries_raw
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingestion_ts
FROM STREAM read_files(
  '/Volumes/workspace/takeda_bronze/raw_landing/ecoa/',
  format => 'json',
  pathGlobFilter => '*.jsonl'
);

CREATE OR REFRESH STREAMING TABLE workspace.takeda_bronze.pv_ae_raw
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingestion_ts
FROM STREAM read_files(
  '/Volumes/workspace/takeda_bronze/raw_landing/pharmacovigilance/',
  format => 'csv',
  pathGlobFilter => 'safety_adverse_events.csv',
  header => true,
  inferSchema => true
);

-- Audit / quarantine layer.
-- `disposition` states what the pipeline did with each logged record so that the
-- Bronze -> Silver row counts can be reconciled exactly:
--   REJECTED              : dropped from Silver
--   SUPERSEDED            : older duplicate replaced by the latest EDC push
--   CORRECTED_AND_PASSED  : auto-corrected (e.g. subject ID regex) and kept in Silver
--   FLAGGED_PASSED        : kept in Silver but escalated (e.g. overdue SAE report)
CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_audit.quarantine_clinical_anomalies
TBLPROPERTIES ("quality" = "quarantine")
AS
WITH ranked_dm AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY USUBJID ORDER BY EDC_LAST_UPD_TS DESC) AS rn
  FROM workspace.takeda_bronze.edc_dm_raw
)
SELECT
  'EDC_DM' AS source_domain,
  USUBJID AS record_key,
  SITEID AS site_id,
  CASE
    WHEN AGE < 18 OR AGE > 120 THEN 'INVALID_AGE_RANGE'
    WHEN to_date(RFICDTC) > to_date(RANDDTC) THEN 'CONSENT_AFTER_RANDOMIZATION'
    WHEN rn > 1 THEN 'DUPLICATE_SUBJECT_RECORD'
    ELSE 'UNKNOWN_DM_DEFECT'
  END AS defect_reason,
  CASE
    WHEN AGE < 18 OR AGE > 120 OR to_date(RFICDTC) > to_date(RANDDTC) THEN 'REJECTED'
    ELSE 'SUPERSEDED'
  END AS disposition,
  current_timestamp() AS quarantined_ts
FROM ranked_dm
WHERE AGE < 18 OR AGE > 120 OR to_date(RFICDTC) > to_date(RANDDTC) OR rn > 1

UNION ALL

SELECT
  'CENTRAL_LAB' AS source_domain,
  ACCESSION_ID AS record_key,
  SITE_CODE AS site_id,
  CASE
    WHEN RESULT_NUM IS NULL OR RESULT_NUM < 0 THEN 'NEGATIVE_OR_NULL_LAB_RESULT'
    WHEN TEST_CD = 'BILI' AND RESULT_UNIT <> 'mg/dL' THEN 'UNIT_MISMATCH_UNCONVERTED'
    WHEN SUBJ_ID NOT LIKE '%-%-%' THEN 'SUBJECT_ID_FORMAT_DRIFT'
    ELSE 'UNKNOWN_LAB_DEFECT'
  END AS defect_reason,
  CASE
    WHEN RESULT_NUM IS NULL OR RESULT_NUM < 0
      OR (TEST_CD = 'BILI' AND RESULT_UNIT <> 'mg/dL') THEN 'REJECTED'
    ELSE 'CORRECTED_AND_PASSED'
  END AS disposition,
  current_timestamp() AS quarantined_ts
FROM workspace.takeda_bronze.central_lab_raw
WHERE RESULT_NUM IS NULL OR RESULT_NUM < 0
   OR (TEST_CD = 'BILI' AND RESULT_UNIT <> 'mg/dL')
   OR SUBJ_ID NOT LIKE '%-%-%'

UNION ALL

SELECT
  'ECOA_PRO' AS source_domain,
  RECORD_UUID AS record_key,
  SITEID AS site_id,
  'OUT_OF_BOUNDS_LIKERT_SCORE' AS defect_reason,
  'REJECTED' AS disposition,
  current_timestamp() AS quarantined_ts
FROM workspace.takeda_bronze.ecoa_diaries_raw
WHERE FATIGUE_NRS < 0 OR FATIGUE_NRS > 10

UNION ALL

SELECT
  'SAFETY_PV' AS source_domain,
  SAFETY_CASE_ID AS record_key,
  SITEID AS site_id,
  CASE
    WHEN AEENDTC IS NOT NULL AND to_date(AEENDTC) < to_date(AESTDTC) THEN 'AE_END_BEFORE_START'
    WHEN AESER = 'Y' AND SAE_REPORTED_DTC IS NULL THEN 'OVERDUE_24H_SAE_REPORTING_SLA'
    ELSE 'UNKNOWN_PV_DEFECT'
  END AS defect_reason,
  CASE
    WHEN AEENDTC IS NOT NULL AND to_date(AEENDTC) < to_date(AESTDTC) THEN 'REJECTED'
    ELSE 'FLAGGED_PASSED'
  END AS disposition,
  current_timestamp() AS quarantined_ts
FROM workspace.takeda_bronze.pv_ae_raw
WHERE (AEENDTC IS NOT NULL AND to_date(AEENDTC) < to_date(AESTDTC))
   OR (AESER = 'Y' AND SAE_REPORTED_DTC IS NULL);

CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_silver.sdtm_dm (
  CONSTRAINT valid_subject_id EXPECT (USUBJID IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_age EXPECT (AGE BETWEEN 18 AND 120) ON VIOLATION DROP ROW,
  CONSTRAINT valid_consent_seq EXPECT (to_date(RFICDTC) <= to_date(RANDDTC)) ON VIOLATION DROP ROW
)
TBLPROPERTIES ("quality" = "silver", "standard" = "CDISC_SDTM_DM")
AS
WITH deduplicated_dm AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY USUBJID ORDER BY EDC_LAST_UPD_TS DESC) AS rn
  FROM workspace.takeda_bronze.edc_dm_raw
)
SELECT
  STUDYID,
  'DM' AS DOMAIN,
  USUBJID,
  SITEID,
  AGE,
  'YEARS' AS AGEU,
  SEX,
  RACE,
  ARM,
  RFICDTC,
  RANDDTC,
  SUBJSTAT,
  EDC_LAST_UPD_TS AS Dtc_Last_Updated
FROM deduplicated_dm
WHERE rn = 1;

-- Subject IDs with a missing hyphen (e.g. SITE1010001) are normalized to SITE-101-0001
-- and kept; the original defect stays visible in the audit layer (CORRECTED_AND_PASSED).
CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_silver.sdtm_lb (
  CONSTRAINT valid_lab_result EXPECT (LBORRES IS NOT NULL AND LBORRES >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_bili_unit EXPECT (NOT (LBTESTCD = 'BILI' AND LBORRESU <> 'mg/dL')) ON VIOLATION DROP ROW
)
TBLPROPERTIES ("quality" = "silver", "standard" = "CDISC_SDTM_LB")
AS SELECT
  STUDY_PROTOCOL AS STUDYID,
  'LB' AS DOMAIN,
  CASE
    WHEN SUBJ_ID NOT LIKE '%-%-%' THEN regexp_replace(SUBJ_ID, '^(SITE)([0-9]{3})([0-9]{4})$', '$1-$2-$3')
    ELSE SUBJ_ID
  END AS USUBJID,
  SITE_CODE AS SITEID,
  ACCESSION_ID AS LBREFID,
  VISIT_CODE AS VISIT,
  COLLECTION_DATE AS LBDTC,
  TEST_CD AS LBTESTCD,
  TEST_NAME AS LBTEST,
  RESULT_NUM AS LBORRES,
  RESULT_UNIT AS LBORRESU,
  REF_LOW AS LBORNRLO,
  REF_HIGH AS LBORNRHI,
  CASE
    WHEN RESULT_NUM > REF_HIGH THEN 'HIGH'
    WHEN RESULT_NUM < REF_LOW THEN 'LOW'
    ELSE 'NORMAL'
  END AS LBNRIND,
  LAB_VENDOR AS LBNAM
FROM workspace.takeda_bronze.central_lab_raw;

CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_silver.sdtm_ae (
  CONSTRAINT valid_ae_dates EXPECT (AEENDTC IS NULL OR to_date(AEENDTC) >= to_date(AESTDTC)) ON VIOLATION DROP ROW
)
TBLPROPERTIES ("quality" = "silver", "standard" = "CDISC_SDTM_AE")
AS SELECT
  STUDYID,
  'AE' AS DOMAIN,
  USUBJID,
  SITEID,
  SAFETY_CASE_ID AS AESPID,
  AETERM,
  AESTDTC,
  AEENDTC,
  AESEV,
  AESER,
  SAE_REPORTED_DTC
FROM workspace.takeda_bronze.pv_ae_raw;

-- AE and ALT are pre-aggregated per subject before joining to DM. Joining the two
-- one-to-many tables directly would multiply every AE row by the number of ALT results.
-- avg_subject_mean_alt is the mean of each subject's own mean ALT (each subject weighted equally).
CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_gold.biostats_patient_safety_summary
TBLPROPERTIES ("quality" = "gold", "consumer" = "Statistical_Programming")
AS
WITH ae_by_subj AS (
  SELECT
    USUBJID,
    COUNT(DISTINCT AESPID) AS subj_total_aes,
    COUNT(DISTINCT CASE WHEN AESER = 'Y' THEN AESPID END) AS subj_serious_aes
  FROM workspace.takeda_silver.sdtm_ae
  GROUP BY USUBJID
),
alt_by_subj AS (
  SELECT
    USUBJID,
    AVG(LBORRES) AS subj_mean_alt
  FROM workspace.takeda_silver.sdtm_lb
  WHERE LBTESTCD = 'ALT'
  GROUP BY USUBJID
)
SELECT
  dm.STUDYID,
  dm.SITEID,
  dm.ARM,
  COUNT(DISTINCT dm.USUBJID) AS enrolled_subjects,
  COALESCE(SUM(ae.subj_total_aes), 0) AS total_adverse_events,
  COALESCE(SUM(ae.subj_serious_aes), 0) AS serious_adverse_events,
  ROUND(AVG(alt.subj_mean_alt), 2) AS avg_subject_mean_alt
FROM workspace.takeda_silver.sdtm_dm dm
LEFT JOIN ae_by_subj ae ON dm.USUBJID = ae.USUBJID
LEFT JOIN alt_by_subj alt ON dm.USUBJID = alt.USUBJID
GROUP BY dm.STUDYID, dm.SITEID, dm.ARM;

-- Row-level reconciliation per feed:
--   unreconciled_rows = bronze_ingested_rows - silver_clean_rows - rejected_rows
-- It should be 0 for every feed. flagged_but_passed_rows are audit entries that
-- still reach Silver (auto-corrected or escalated) and are NOT part of that equation.
CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_gold.dataops_reconciliation_kpis
TBLPROPERTIES ("quality" = "gold", "consumer" = "Data_Enablement_Ops")
AS
WITH bronze AS (
  SELECT 'EDC_DM' AS feed_name, COUNT(*) AS bronze_ingested_rows FROM workspace.takeda_bronze.edc_dm_raw
  UNION ALL
  SELECT 'CENTRAL_LAB', COUNT(*) FROM workspace.takeda_bronze.central_lab_raw
  UNION ALL
  SELECT 'SAFETY_PV', COUNT(*) FROM workspace.takeda_bronze.pv_ae_raw
),
silver AS (
  SELECT 'EDC_DM' AS feed_name, COUNT(*) AS silver_clean_rows FROM workspace.takeda_silver.sdtm_dm
  UNION ALL
  SELECT 'CENTRAL_LAB', COUNT(*) FROM workspace.takeda_silver.sdtm_lb
  UNION ALL
  SELECT 'SAFETY_PV', COUNT(*) FROM workspace.takeda_silver.sdtm_ae
),
audit AS (
  SELECT
    source_domain AS feed_name,
    SUM(CASE WHEN disposition IN ('REJECTED', 'SUPERSEDED') THEN 1 ELSE 0 END) AS rejected_rows,
    SUM(CASE WHEN disposition IN ('CORRECTED_AND_PASSED', 'FLAGGED_PASSED') THEN 1 ELSE 0 END) AS flagged_but_passed_rows
  FROM workspace.takeda_audit.quarantine_clinical_anomalies
  GROUP BY source_domain
)
SELECT
  b.feed_name,
  b.bronze_ingested_rows,
  s.silver_clean_rows,
  COALESCE(a.rejected_rows, 0) AS rejected_rows,
  COALESCE(a.flagged_but_passed_rows, 0) AS flagged_but_passed_rows,
  b.bronze_ingested_rows - s.silver_clean_rows - COALESCE(a.rejected_rows, 0) AS unreconciled_rows,
  ROUND(s.silver_clean_rows * 100.0 / NULLIF(b.bronze_ingested_rows, 0), 2) AS pass_rate_pct
FROM bronze b
JOIN silver s ON b.feed_name = s.feed_name
LEFT JOIN audit a ON b.feed_name = a.feed_name;
