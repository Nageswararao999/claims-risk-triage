"""One-time cutover for the Claims Leakage Triage Medallion Pipeline.

Renames the generator-created gold tables to *_generator_backup so the
pipeline can publish its own gold_claim_summary / gold_claim_risk
materialized views under the exact same fully-qualified names (the Genie
agent is wired to those names). No data is lost: the renamed tables remain
queryable as backups, and the raw data is also preserved in
/Volumes/workspace/default/claims_ingest, from which the pipeline rebuilds
both gold tables.

This file lives at the pipeline root (outside transformations/) so it is NOT
pipeline source. Run it manually once, right before the first pipeline update.
"""
spark.sql(
    "ALTER TABLE workspace.default.gold_claim_summary "
    "RENAME TO workspace.default.gold_claim_summary_generator_backup"
)
spark.sql(
    "ALTER TABLE workspace.default.gold_claim_risk "
    "RENAME TO workspace.default.gold_claim_risk_generator_backup"
)
print("Renamed generator-created gold tables to *_generator_backup; the pipeline will now publish the fresh gold tables.")
