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

CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_audit.quarantine_clinical_anomalies
TBLPROPERTIES ("quality" = "quarantine")
AS
SELECT
  'EDC_DM' AS source_domain,
  USUBJID AS record_key,
  SITEID AS site_id,
  CASE
    WHEN AGE < 18 OR AGE > 120 THEN 'INVALID_AGE_RANGE'
    WHEN to_date(RFICDTC) > to_date(RANDDTC) THEN 'CONSENT_AFTER_RANDOMIZATION'
    ELSE 'DUPLICATE_SUBJECT_RECORD'
  END AS defect_reason,
  current_timestamp() AS quarantined_ts
FROM workspace.takeda_bronze.edc_dm_raw
WHERE AGE < 18 OR AGE > 120 OR to_date(RFICDTC) > to_date(RANDDTC)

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
FROM workspace.takeda_bronze.central_lab_raw
WHERE SUBJ_ID LIKE '%-%-%';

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

CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_gold.biostats_patient_safety_summary
TBLPROPERTIES ("quality" = "gold", "consumer" = "Statistical_Programming")
AS SELECT
  dm.STUDYID,
  dm.SITEID,
  dm.ARM,
  COUNT(DISTINCT dm.USUBJID) AS enrolled_subjects,
  COUNT(DISTINCT ae.AESPID) AS total_adverse_events,
  SUM(CASE WHEN ae.AESER = 'Y' THEN 1 ELSE 0 END) AS serious_adverse_events,
  ROUND(AVG(lb.LBORRES), 2) AS avg_alt_level
FROM workspace.takeda_silver.sdtm_dm dm
LEFT JOIN workspace.takeda_silver.sdtm_ae ae ON dm.USUBJID = ae.USUBJID
LEFT JOIN workspace.takeda_silver.sdtm_lb lb ON dm.USUBJID = lb.USUBJID AND lb.LBTESTCD = 'ALT'
GROUP BY dm.STUDYID, dm.SITEID, dm.ARM;

CREATE OR REFRESH MATERIALIZED VIEW workspace.takeda_gold.dataops_reconciliation_kpis
TBLPROPERTIES ("quality" = "gold", "consumer" = "Data_Enablement_Ops")
AS
SELECT
  'EDC_DM' AS feed_name,
  (SELECT COUNT(*) FROM workspace.takeda_bronze.edc_dm_raw) AS bronze_ingested_rows,
  (SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_dm) AS silver_clean_rows,
  (SELECT COUNT(*) FROM workspace.takeda_audit.quarantine_clinical_anomalies WHERE source_domain = 'EDC_DM') AS quarantined_rows,
  ROUND((SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_dm) * 100.0 / NULLIF((SELECT COUNT(*) FROM workspace.takeda_bronze.edc_dm_raw), 0), 2) AS pass_rate_pct
UNION ALL
SELECT
  'CENTRAL_LAB' AS feed_name,
  (SELECT COUNT(*) FROM workspace.takeda_bronze.central_lab_raw) AS bronze_ingested_rows,
  (SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_lb) AS silver_clean_rows,
  (SELECT COUNT(*) FROM workspace.takeda_audit.quarantine_clinical_anomalies WHERE source_domain = 'CENTRAL_LAB') AS quarantined_rows,
  ROUND((SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_lb) * 100.0 / NULLIF((SELECT COUNT(*) FROM workspace.takeda_bronze.central_lab_raw), 0), 2) AS pass_rate_pct
UNION ALL
SELECT
  'SAFETY_PV' AS feed_name,
  (SELECT COUNT(*) FROM workspace.takeda_bronze.pv_ae_raw) AS bronze_ingested_rows,
  (SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_ae) AS silver_clean_rows,
  (SELECT COUNT(*) FROM workspace.takeda_audit.quarantine_clinical_anomalies WHERE source_domain = 'SAFETY_PV') AS quarantined_rows,
  ROUND((SELECT COUNT(*) FROM workspace.takeda_silver.sdtm_ae) * 100.0 / NULLIF((SELECT COUNT(*) FROM workspace.takeda_bronze.pv_ae_raw), 0), 2) AS pass_rate_pct;
