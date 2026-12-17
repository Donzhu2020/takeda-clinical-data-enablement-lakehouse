# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical Data Enablement & Vendor Quality Lakehouse: setup and synthetic data generator
# MAGIC **Version:** v3 (see `CHANGELOG.md` in the repository for the release history)
# MAGIC
# MAGIC Creates the Unity Catalog schemas and landing volume, then generates synthetic multi-vendor
# MAGIC clinical trial files (EDC, central lab, eCOA, pharmacovigilance, vendor manifest) for protocol `ONC-2026-304`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Create Medallion & Audit Schemas (GxP-compliant architecture)
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.takeda_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.takeda_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.takeda_gold;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.takeda_audit;
# MAGIC
# MAGIC -- 2. Create Managed Volume for external vendor landing files
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.takeda_bronze.raw_landing;
# MAGIC
# MAGIC -- 3. Verify volume creation
# MAGIC SHOW VOLUMES IN workspace.takeda_bronze;

# COMMAND ----------

import os
import uuid
import numpy as np
import pandas as pd
from datetime import datetime, timedelta

output_dir = "/Volumes/workspace/takeda_bronze/raw_landing"
seed = 42
num_patients = 600

rng = np.random.default_rng(seed)
for sub in ["edc", "central_lab", "ecoa", "pharmacovigilance", "vendor_manifest"]:
    os.makedirs(os.path.join(output_dir, sub), exist_ok=True)

study_id = "ONC-2026-304"
study_start = datetime(2025, 6, 1)

# 1. Sites & Vendors Metadata
sites = [
    {"site_id": "SITE-101", "country": "USA", "region": "NA", "site_name": "Boston Oncology Institute", "ecoa_vendor": "VendorA_ePRO"},
    {"site_id": "SITE-102", "country": "USA", "region": "NA", "site_name": "Houston Cancer Center", "ecoa_vendor": "VendorA_ePRO"},
    {"site_id": "SITE-103", "country": "USA", "region": "NA", "site_name": "Seattle Pacific Medical", "ecoa_vendor": "VendorA_ePRO"},
    {"site_id": "SITE-201", "country": "DEU", "region": "EU", "site_name": "Charite Berlin Trial Unit", "ecoa_vendor": "VendorB_EU_eCOA"},
    {"site_id": "SITE-202", "country": "FRA", "region": "EU", "site_name": "Institut Curie Paris", "ecoa_vendor": "VendorB_EU_eCOA"},
    {"site_id": "SITE-203", "country": "ESP", "region": "EU", "site_name": "Vall d'Hebron Barcelona", "ecoa_vendor": "VendorB_EU_eCOA"},
    {"site_id": "SITE-301", "country": "JPN", "region": "APAC", "site_name": "Tokyo National Cancer Hosp", "ecoa_vendor": "VendorA_ePRO"},
    {"site_id": "SITE-302", "country": "AUS", "region": "APAC", "site_name": "Melbourne Clinical Research", "ecoa_vendor": "VendorA_ePRO"},
]
sites_df = pd.DataFrame(sites)

# 2. EDC: Demographics (DM) & Visit Schedule (SV)
arms = ["Placebo", "DrugX_100mg", "DrugX_200mg"]
sexes = ["M", "F"]
races = ["WHITE", "ASIAN", "BLACK OR AFRICAN AMERICAN", "OTHER"]

dm_rows, sv_rows = [], []
visit_offsets = [
    ("SCR", "Screening", -14), ("BL", "Baseline / Day 1", 0), ("W2", "Week 2", 14),
    ("W4", "Week 4", 28), ("W8", "Week 8", 56), ("W12", "Week 12", 84), ("EOT", "End of Treatment", 112),
]

for i in range(1, num_patients + 1):
    site = sites[rng.integers(0, len(sites))]
    subj_id = f"{site['site_id']}-{i:04d}"
    icf_date = study_start + timedelta(days=int(rng.integers(0, 365)))
    rand_date = icf_date + timedelta(days=int(rng.integers(7, 21)))
    arm = str(rng.choice(arms, p=[0.33, 0.34, 0.33]))
    age = int(rng.integers(24, 82))
    status = str(rng.choice(["ONGOING", "COMPLETED", "DISCONTINUED"], p=[0.55, 0.30, 0.15]))

    # ANOMALY 1: Informed consent date later than randomization date (~1.5%)
    if rng.random() < 0.015:
        icf_date = rand_date + timedelta(days=int(rng.integers(1, 5)))
    # ANOMALY 2: Extreme age outliers (-5 or 148) (~1%)
    if rng.random() < 0.01:
        age = int(rng.choice([-5, 148]))

    dm_rows.append({
        "STUDYID": study_id, "SITEID": site["site_id"], "USUBJID": subj_id,
        "AGE": age, "SEX": str(rng.choice(sexes)),
        "RACE": str(rng.choice(races, p=[0.6, 0.22, 0.13, 0.05])),
        "ARM": arm, "RFICDTC": icf_date.strftime("%Y-%m-%d"),
        "RANDDTC": rand_date.strftime("%Y-%m-%d"), "SUBJSTAT": status,
        "EDC_LAST_UPD_TS": (rand_date + timedelta(days=int(rng.integers(1, 120)))).strftime("%Y-%m-%dT%H:%M:%S"),
    })

    max_visits = len(visit_offsets) if status != "DISCONTINUED" else int(rng.integers(2, len(visit_offsets)))
    for v_idx in range(max_visits):
        v_code, v_name, offset = visit_offsets[v_idx]
        planned_dt = rand_date + timedelta(days=offset)
        drift = int(rng.integers(-3, 4)) if rng.random() > 0.06 else int(rng.choice([-14, 15]))
        actual_dt = planned_dt + timedelta(days=drift)
        sv_rows.append({
            "STUDYID": study_id, "SITEID": site["site_id"], "USUBJID": subj_id,
            "VISITNUM": v_idx + 1, "VISIT": v_code, "VISITNAME": v_name,
            "SVSTDTC": actual_dt.strftime("%Y-%m-%d"), "PLANNED_DTC": planned_dt.strftime("%Y-%m-%d"),
            "WINDOW_DEV_DAYS": drift,
        })

dm_df = pd.DataFrame(dm_rows)
sv_df = pd.DataFrame(sv_rows)

# ANOMALY 3: Duplicate subject records pushed by EDC vendor (same ISO-8601 format as the originals)
dups = dm_df.sample(n=max(3, int(num_patients * 0.01)), random_state=seed).copy()
dups["EDC_LAST_UPD_TS"] = (pd.to_datetime(dups["EDC_LAST_UPD_TS"]) + pd.Timedelta(hours=4)).dt.strftime("%Y-%m-%dT%H:%M:%S")
dm_df = pd.concat([dm_df, dups], ignore_index=True)

# 3. Central Lab Vendor Feed (LB)
lab_tests = [
    {"LBTESTCD": "ALT", "LBTEST": "Alanine Aminotransferase", "UNIT": "U/L", "MEAN": 28.0, "SD": 12.0, "LOW": 7.0, "HIGH": 56.0},
    {"LBTESTCD": "AST", "LBTEST": "Aspartate Aminotransferase", "UNIT": "U/L", "MEAN": 26.0, "SD": 10.0, "LOW": 10.0, "HIGH": 40.0},
    {"LBTESTCD": "BILI", "LBTEST": "Bilirubin", "UNIT": "mg/dL", "MEAN": 0.7, "SD": 0.25, "LOW": 0.1, "HIGH": 1.2},
    {"LBTESTCD": "HGB", "LBTEST": "Hemoglobin", "UNIT": "g/dL", "MEAN": 13.8, "SD": 1.4, "LOW": 12.0, "HIGH": 17.5},
]
lab_rows = []
lab_rows_skipped_outage = 0  # rows the vendor never delivered (used by the manifest)

for row in sv_df.itertuples():
    # ANOMALY 4 (vendor disruption): EU central lab SFTP outage causing missing feeds
    if row.SITEID in ("SITE-202", "SITE-203") and "2026-02-01" <= row.SVSTDTC <= "2026-03-15":
        lab_rows_skipped_outage += len(lab_tests)
        continue
    for test in lab_tests:
        val = max(0.05, round(float(rng.normal(test["MEAN"], test["SD"])), 2))
        unit = test["UNIT"]
        # ANOMALY 5: Unconverted unit mismatch (umol/L vs mg/dL)
        if test["LBTESTCD"] == "BILI" and row.SITEID == "SITE-201" and rng.random() < 0.25:
            unit = "umol/L"
        # ANOMALY 6: Invalid negative lab result (-99) or null value
        if rng.random() < 0.01:
            val = -99.0 if rng.random() < 0.5 else np.nan
        # ANOMALY 7: Subject ID format drift (missing hyphen)
        lab_subj_id = row.USUBJID.replace("-", "") if rng.random() < 0.012 else row.USUBJID

        lab_rows.append({
            "ACCESSION_ID": f"LAB-{uuid.uuid4().hex[:10].upper()}", "STUDY_PROTOCOL": study_id,
            "SITE_CODE": row.SITEID, "SUBJ_ID": lab_subj_id, "VISIT_CODE": row.VISIT,
            "COLLECTION_DATE": row.SVSTDTC, "TEST_CD": test["LBTESTCD"], "TEST_NAME": test["LBTEST"],
            "RESULT_NUM": val, "RESULT_UNIT": unit, "REF_LOW": test["LOW"], "REF_HIGH": test["HIGH"],
            "LAB_VENDOR": "GlobalCentralLabs_Inc",
            "BATCH_FILE_TS": (datetime.strptime(row.SVSTDTC, "%Y-%m-%d") + timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S"),
        })
lab_df = pd.DataFrame(lab_rows)

# 4. eCOA Patient Diaries (JSONL)
site_vendor_map = sites_df.set_index("site_id")["ecoa_vendor"].to_dict()
ecoa_rows = []
for row in dm_df.drop_duplicates("USUBJID").itertuples():
    start_dt = datetime.strptime(row.RANDDTC, "%Y-%m-%d")
    for wk in range(1, 10):
        diary_dt = start_dt + timedelta(days=wk * 7)
        if diary_dt > datetime(2026, 12, 10) or rng.random() < 0.15:
            continue
        # ANOMALY 8: Out-of-bounds Likert score (99 outside 0-10 scale)
        fatigue_score = 99 if rng.random() < 0.015 else int(rng.integers(0, 11))
        ecoa_rows.append({
            "RECORD_UUID": str(uuid.uuid4()), "VENDOR_NAME": site_vendor_map[row.SITEID],
            "STUDYID": study_id, "SITEID": row.SITEID, "USUBJID": row.USUBJID,
            "ASSESSMENT_WEEK": wk, "DIARY_DATE": diary_dt.strftime("%Y-%m-%d"),
            "FATIGUE_NRS": fatigue_score, "PAIN_NRS": int(rng.integers(0, 11)),
        })
ecoa_df = pd.DataFrame(ecoa_rows)

# 5. Pharmacovigilance (AE/SAE)
ae_rows = []
for row in dm_df.drop_duplicates("USUBJID").itertuples():
    rand_dt = datetime.strptime(row.RANDDTC, "%Y-%m-%d")
    if rng.random() < 0.35:
        onset_dt = rand_dt + timedelta(days=int(rng.integers(2, 60)))
        is_sae = "Y" if rng.random() < 0.15 else "N"
        end_dt = (onset_dt + timedelta(days=int(rng.integers(3, 20)))).strftime("%Y-%m-%d")
        # ANOMALY 9: Adverse event end date earlier than start date
        if rng.random() < 0.02:
            end_dt = (onset_dt - timedelta(days=3)).strftime("%Y-%m-%d")
        # ANOMALY 10: Serious Adverse Event (SAE) missing 24h regulatory report timestamp
        sae_rep = (onset_dt + timedelta(days=1)).strftime("%Y-%m-%d") if is_sae == "Y" else None
        if is_sae == "Y" and rng.random() < 0.15:
            sae_rep = None
        ae_rows.append({
            "SAFETY_CASE_ID": f"PV-{uuid.uuid4().hex[:8].upper()}", "STUDYID": study_id,
            "SITEID": row.SITEID, "USUBJID": row.USUBJID, "AETERM": "ALT increased" if is_sae == "Y" else "Fatigue",
            "AESTDTC": onset_dt.strftime("%Y-%m-%d"), "AEENDTC": end_dt,
            "AESEV": "SEVERE" if is_sae == "Y" else "MILD", "AESER": is_sae, "SAE_REPORTED_DTC": sae_rep,
        })
ae_df = pd.DataFrame(ae_rows)

# 6. Vendor Manifest (record counts are derived from the generated data, not hard-coded)
total_rows_landed = len(dm_df) + len(sv_df) + len(lab_df) + len(ecoa_df) + len(ae_df)
manifest_df = pd.DataFrame([
    {"batch_id": "BATCH-2026-02-15-LAB", "vendor": "GlobalCentralLabs_Inc", "feed": "central_lab", "status": "FAILED_SFTP_TIMEOUT", "affected_sites": "SITE-202,SITE-203", "records_expected": lab_rows_skipped_outage, "records_landed": 0, "incident_ticket": "INC-8841"},
    {"batch_id": "BATCH-2026-05-01-ALL", "vendor": "ALL_VENDORS", "feed": "all", "status": "SUCCESS", "affected_sites": "ALL", "records_expected": total_rows_landed, "records_landed": total_rows_landed, "incident_ticket": None},
])

# Write files to Unity Catalog Volume
sites_df.to_csv(f"{output_dir}/edc/sites.csv", index=False)
dm_df.to_csv(f"{output_dir}/edc/demographics_dm.csv", index=False)
sv_df.to_csv(f"{output_dir}/edc/subject_visits_sv.csv", index=False)
lab_df.to_parquet(f"{output_dir}/central_lab/central_lab_results.parquet", index=False)
ecoa_df.to_json(f"{output_dir}/ecoa/ecoa_patient_diaries.jsonl", orient="records", lines=True)
ae_df.to_csv(f"{output_dir}/pharmacovigilance/safety_adverse_events.csv", index=False)
manifest_df.to_csv(f"{output_dir}/vendor_manifest/ingestion_manifest.csv", index=False)

print(f"Successfully generated clinical trial demo datasets in {output_dir}:")
print(f"  - DM (Demographics): {len(dm_df)} rows | SV (Subject Visits): {len(sv_df)} rows")
print(f"  - LB (Central Lab):  {len(lab_df)} rows (not delivered due to SFTP outage: {lab_rows_skipped_outage}) | eCOA (Patient Diaries): {len(ecoa_df)} rows | AE (Safety): {len(ae_df)} rows")
