"""One-time cutover utility for the Claims Leakage Triage Medallion Pipeline.

Renames pre-existing gold tables to *_generator_backup so the pipeline can
publish its own gold_claim_summary / gold_claim_risk materialized views under
the same names. No data is lost: the renamed tables remain queryable as
backups, and the raw data also stays in the claims ingestion volume, from
which the pipeline rebuilds both gold tables.

Catalog and schema come from widgets, so this runs in any environment:

dbutils.widgets / job parameters: catalog, schema

This file lives at the pipeline root (outside transformations/) so it is NOT
pipeline source. Run it manually once, right before the first pipeline update,
only if gold tables with those names already exist.
"""

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

for table in ("gold_claim_summary", "gold_claim_risk"):
    source = f"{catalog}.{schema}.{table}"
    backup = f"{source}_generator_backup"
    if spark.catalog.tableExists(source):
        if not spark.catalog.tableExists(backup):
            spark.sql(f"ALTER TABLE {source} RENAME TO {backup}")
            print(f"Renamed {source} to {backup}")
        else:
            print(f"Backup {backup} already exists; leaving {source} in place")
    else:
        print(f"No existing {source}; nothing to do")

