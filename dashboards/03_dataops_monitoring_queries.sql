-- AI/BI Dashboard datasets (plain SELECT statements only).
-- Audit-history checks such as DESCRIBE HISTORY are not valid dashboard datasets;
-- see the "Verify Governance" step in the README instead.

-- Dataset 1: Pipeline_Reconciliation_KPIs
SELECT
  feed_name,
  bronze_ingested_rows,
  silver_clean_rows,
  rejected_rows,
  flagged_but_passed_rows,
  unreconciled_rows,
  pass_rate_pct
FROM workspace.takeda_gold.dataops_reconciliation_kpis
ORDER BY feed_name;

-- Dataset 2: Quarantine_Defect_Breakdown
SELECT
  source_domain,
  site_id,
  defect_reason,
  disposition,
  COUNT(*) AS defect_count
FROM workspace.takeda_audit.quarantine_clinical_anomalies
GROUP BY source_domain, site_id, defect_reason, disposition
ORDER BY defect_count DESC;

-- Dataset 3: Biostats_Safety_Delivery
SELECT
  STUDYID,
  SITEID,
  ARM,
  enrolled_subjects,
  total_adverse_events,
  serious_adverse_events,
  avg_subject_mean_alt
FROM workspace.takeda_gold.biostats_patient_safety_summary
ORDER BY SITEID, ARM;
