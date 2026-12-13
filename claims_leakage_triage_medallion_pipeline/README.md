# Claims Leakage Triage Medallion Pipeline

Self-contained Declarative Automation Bundle (DAB): a Lakeflow Spark Declarative Pipeline (bronze / silver / gold) for early claims leakage and litigation triage, the synthetic source data it needs, and a one-click deploy-and-run job.

## Contents

- src/claims_leakage_triage_medallion_pipeline/transformations/ - pipeline source code (bronze, silver, gold)
- data/ - 10 synthetic source CSVs (~750 KB) shipped with the bundle
- src/claims_leakage_triage_medallion_pipeline/seed_data.ipynb - creates the workspace.default.claims_ingest volume if missing and copies the CSVs in
- resources/ - pipeline and job definitions
- databricks.yml - bundle configuration (dev / staging / prod targets, no hardcoded user paths)

## Deploy and run in the target workspace

In the target workspace (https://dbc-22b8afa8-5c3a.cloud.databricks.com):

1. Get this code there: clone the Git repo into a Git folder, or upload and unzip the bundle zip.
2. From a terminal authenticated to that workspace, run:

databricks auth login https://dbc-22b8afa8-5c3a.cloud.databricks.com (once per machine)

cd claims_leakage_triage_medallion_pipeline

databricks bundle validate --strict --target staging

databricks bundle deploy --target staging

databricks bundle run claims_leakage_triage_deploy_and_run --target staging

The last command runs the "Claims Leakage Triage Medallion Pipeline Deploy and Run" job: it seeds the volume with the bundled CSVs and rebuilds every bronze/silver/gold table. No other setup is required.

## Targets

- dev - development workspace (development mode, source-linked)
- staging - https://dbc-22b8afa8-5c3a.cloud.databricks.com
- prod - production workspace

The pipeline publishes gold_claim_summary and gold_claim_risk (2,135 rows each) to workspace.default.
