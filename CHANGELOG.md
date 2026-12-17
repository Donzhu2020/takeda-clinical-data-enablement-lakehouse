# Changelog

All notable changes to the **Clinical Data Enablement & Vendor Quality Lakehouse** project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Each release is marked with a Git tag named after the version (`v1`, `v2`, `v3`).

## [v3] - 2026-12-16
### Added
- `CHANGELOG.md` and Git tags (`v1`, `v2`, `v3`) so each iteration of the project can be inspected and compared.
- The generator notebook opens with a markdown header cell showing the project version (`v3`).
- README "Statistical Definitions" section (subject-level aggregation, `avg_subject_mean_alt`, SAE counting, `pass_rate_pct`).
- The data generator's summary output now reports how many lab rows were never delivered because of the simulated EU SFTP outage, so the vendor manifest value can be checked against the log.

### Changed
- README changelog headings now use the same version numbers as the Git tags.

## [v2] - 2026-12-16
### Added
- **Disposition-aware audit layer**: `takeda_audit.quarantine_clinical_anomalies` has a new `disposition` column with the values `REJECTED`, `SUPERSEDED` (older duplicate EDC push), `CORRECTED_AND_PASSED` (auto-normalized subject ID) and `FLAGGED_PASSED` (overdue SAE report, record kept in Silver).
- **Duplicate record auditing**: a window function (`rn > 1`) logs superseded duplicate EDC pushes, so the `DUPLICATE_SUBJECT_RECORD` branch is reachable.
- **Row-level reconciliation**: `takeda_gold.dataops_reconciliation_kpis` exposes `rejected_rows`, `flagged_but_passed_rows` and `unreconciled_rows` (`bronze_ingested_rows - silver_clean_rows - rejected_rows`, expected to be `0` for every feed).
- Vendor manifest record counts are derived from the generated data (rows lost to the simulated SFTP outage; total rows landed) instead of being hard-coded.
- README: synthetic-data disclaimer, reconciliation section and detailed changelog tables.

### Changed
- `avg_alt_level` renamed to `avg_subject_mean_alt` (mean of per-subject mean ALT) in the Gold mart and in dashboard Dataset 3.
- Dashboard Datasets 1 and 2 updated for the new reconciliation and `disposition` columns.
- README and generator now consistently describe **10** simulated vendor anomalies (9 record-level defects and 1 feed outage); generator comments are numbered 1-10.

### Fixed
- **Subject ID normalization**: removed the `LIKE '%-%-%'` filter in `takeda_silver.sdtm_lb` that dropped hyphen-less IDs (for example `SITE1010001`) before `regexp_replace` could normalize them.
- **Join fan-out in the safety mart**: AE and ALT results are pre-aggregated per `USUBJID` before joining to `sdtm_dm`, so serious adverse events are no longer multiplied by the number of ALT results.
- **Timestamp consistency**: all EDC, duplicate and lab batch timestamps use `%Y-%m-%dT%H:%M:%S`.

### Removed
- Dashboard Dataset 4 (`DESCRIBE HISTORY`), which is not a plain `SELECT` and cannot back an AI/BI dataset. The audit-history check now lives in the README's "Verify Governance" step.

## [v1] - 2026-12-16
### Added
- End-to-end Databricks medallion architecture (`takeda_bronze`, `takeda_silver`, `takeda_gold`, `takeda_audit`) on Unity Catalog.
- Synthetic multi-vendor clinical data generator simulating EDC, Central Lab, eCOA and Pharmacovigilance feeds for protocol `ONC-2026-304`.
- Lakeflow declarative pipeline with Auto Loader ingestion, CDISC SDTM mapping (`DM`, `LB`, `AE`) and declarative `EXPECT` quality constraints.
- AI/BI DataOps monitoring dashboard SQL datasets.
