# Clinical Data Enablement & Vendor Quality Lakehouse (Databricks)

An end-to-end, GxP-aligned clinical data engineering and DataOps observability solution built on **Databricks Unity Catalog**, **Lakeflow Declarative Pipelines (DLT)**, and **AI/BI Dashboards**. 

Designed to simulate real-world **Functional Service Provider (FSP)** operations for global oncology clinical trials (`Protocol: ONC-2026-304`), this project demonstrates automated multi-vendor ingestion, data quality quarantine, CDISC SDTM standardization, and ALCOA+ audit traceability.

---

## Architecture Overview

```text
[External Clinical Vendors]         [Databricks Unity Catalog Lakehouse]
  ├── EDC (CSV)             ──┐
  ├── Central Lab (Parquet) ──┼──► Volume: raw_landing ──► Bronze (Auto Loader Streaming)
  ├── eCOA Diaries (JSONL)  ──┤                                │
  └── Safety / PV (CSV)     ──┘                                ├──► Audit / Quarantine (Defect RCA & SLA Tracking)
                                                               └──► Silver (CDISC SDTM: DM, LB, AE + Expectations)
                                                                      │
                                                                      ▼
                                                                    Gold (Biostats Delivery & Reconciliation KPIs)
                                                                      │
                                                                      ▼
                                                             AI/BI DataOps Dashboard
```

### Medallion & Governance Layers (`workspace` Catalog)
* **`takeda_bronze`**: Immutable raw ingestion layer powered by Auto Loader (`STREAM read_files`), capturing `_metadata.file_path` and ingestion timestamps for full provenance.
* **`takeda_audit`**: Dedicated quarantine layer (`quarantine_clinical_anomalies`) isolating defective vendor records with root-cause classifications without halting downstream pipelines.
* **`takeda_silver`**: Standardized **CDISC SDTM** domains (`sdtm_dm`, `sdtm_lb`, `sdtm_ae`) enforced by declarative `EXPECT` data quality constraints and window-based deduplication.
* **`takeda_gold`**: Analytics-ready marts for Statistical Programming (`biostats_patient_safety_summary`) and DataOps end-to-end row reconciliation (`dataops_reconciliation_kpis`).

---

## Simulated Multi-Vendor Anomalies & DataOps Controls

To reflect operational challenges in FSP clinical data management, the synthetic generator injects **11 realistic data defects** across 8 global sites (NA, EU, APAC):

| Domain / Feed | Injected Vendor Anomaly | Automated Pipeline Control |
| :--- | :--- | :--- |
| **EDC (`DM`)** | Informed consent date after randomization date (GCP violation) | Quarantined as `CONSENT_AFTER_RANDOMIZATION`; dropped from Silver |
| **EDC (`DM`)** | Out-of-range subject ages (`-5`, `148`) | Quarantined as `INVALID_AGE_RANGE`; blocked by `valid_age` expectation |
| **EDC (`DM`)** | Duplicate subject pushes from EDC vendor | Deduplicated via `ROW_NUMBER()` keeping latest `EDC_LAST_UPD_TS` |
| **Central Lab (`LB`)** | Unconverted European units (`umol/L` vs `mg/dL` for Bilirubin) | Quarantined as `UNIT_MISMATCH_UNCONVERTED` to prevent skewed safety stats |
| **Central Lab (`LB`)** | Instrument error codes (`-99.0`) and null results | Quarantined as `NEGATIVE_OR_NULL_LAB_RESULT` |
| **Central Lab (`LB`)** | Subject ID format drift (missing hyphens, e.g., `SITE1010001`) | Flagged in Audit; normalized via regex pattern matching |
| **Central Lab (`LB`)** | EU site SFTP outage (`SITE-202`, `SITE-203`) | Tracked via vendor ingestion manifest (`INC-8841`) |
| **eCOA (`PRO`)** | Out-of-bounds Likert fatigue scores (`99` on a `0–10` scale) | Quarantined as `OUT_OF_BOUNDS_LIKERT_SCORE` |
| **Safety (`PV/AE`)** | Adverse event end date preceding start date | Quarantined as `AE_END_BEFORE_START` |
| **Safety (`PV/AE`)** | Serious Adverse Events (SAE) missing 24-hour regulatory reporting timestamp | Flagged as `OVERDUE_24H_SAE_REPORTING_SLA` for immediate PV escalation |

---

## Compliance & GxP Readiness (ALCOA+)
* **Attributable & Traceable**: Every Bronze record retains source file lineage (`_metadata.file_path`) and ingestion timestamps; Unity Catalog tracks column-level lineage from raw vendor files to Gold biostatistics views.
* **Accurate & Consistent**: Declarative Lakeflow `CONSTRAINTS` enforce SDTM domain integrity while preserving rejected records in `takeda_audit` for vendor CAPA (Corrective and Preventive Action).
* **Enduring & Auditable**: Delta Lake transaction logs enable full version history (`DESCRIBE HISTORY`) and point-in-time Time Travel snapshots for regulatory inspections.

---

## How to Run (Databricks Free Edition / Serverless)
1. **Setup & Generate Data**: Import `notebooks/01_setup_and_generate_clinical_data.py` into Databricks, attach to Serverless compute, and run both cells to provision Unity Catalog schemas/volumes and generate synthetic vendor files.
2. **Deploy Lakeflow Pipeline**: Create an ETL Pipeline in Databricks (`takeda_clinical_data_pipeline`), add `pipelines/02_clinical_lakeflow_pipeline.sql` under `transformations/`, and click **Run pipeline**.
3. **Launch DataOps Dashboard**: Create an AI/BI Dashboard using the three SQL datasets in `dashboards/03_dataops_monitoring_queries.sql` to monitor pass rates, defect breakdowns by site/vendor, and subject safety summaries.
