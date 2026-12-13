# Claims Leakage Triage Medallion Pipeline

Self-contained Declarative Automation Bundle (DAB): a Lakeflow Spark Declarative
Pipeline (bronze / silver / gold) for early claims leakage and litigation triage,
a synthetic-data generator, and a one-click install job. The bundle carries code
only - it generates its own synthetic data at install time.

## Install in any workspace

1. Get this code into the target workspace: clone the Git repo into a Git folder,
   or upload and unzip the bundle zip.
2. From a terminal authenticated to that workspace:

        cd claims_leakage_triage_medallion_pipeline
        databricks bundle validate --strict --target staging
        databricks bundle deploy --target staging
        databricks bundle run claims_leakage_triage_deploy_and_run --target staging

The last command runs the "Claims Leakage Triage Medallion Pipeline Deploy and Run"
job: it creates the claims_ingest volume, generates 10 synthetic source CSVs, and
rebuilds every bronze/silver/gold table. No other setup is required.

## Configuration (variables only)

Catalog and schema come from bundle variables - override at deploy time, e.g.:

        databricks bundle deploy --target staging --var="catalog=main" --var="schema=claims_triage"

- `pipeline_name` - display name of the pipeline (default "Claims Leakage Triage Medallion Pipeline")
- `catalog` - catalog for the pipeline tables and data volume (default `workspace`)
- `schema` - schema for the pipeline tables and data volume (default `default`)

No workspace URL, user path, email, warehouse id, or token appears in any file.
Targets carry no host: the bundle deploys to whatever workspace the CLI is
authenticated against, so the same code installs anywhere.

## Contents

- `src/claims_leakage_triage_medallion_pipeline/transformations/` - pipeline source code (bronze, silver, gold)
- `src/claims_leakage_triage_medallion_pipeline/generate_data.ipynb` - synthetic data generator (run by the job)
- `src/claims_leakage_triage_medallion_pipeline/cutover_drop_gold.py` - optional utility to back up pre-existing gold tables (widgets: catalog, schema)
- `resources/` - pipeline and job definitions
- `databricks.yml` - bundle configuration (dev / staging / prod targets, all hostless)

The pipeline publishes `gold_claim_summary` and `gold_claim_risk` (one row per
validated claim) into the configured catalog and schema.
