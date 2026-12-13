"""Gold layer: curated claim-level summary (one row per claim).

Joins validated silver claims to member, provider, and payment-aggregate data
on reliable keys (member_id, provider_id, claim_id) without inflating totals,
and derives processing-time metrics. Schema matches the existing
workspace.default.gold_claim_summary consumed by the Genie agent.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_claim_summary",
    comment="Curated claim-level Gold table: one row per claim with member, policy, provider, category, status, key dates, and submitted/approved/adjusted/paid amounts. Joins 1:1 to gold_claim_risk on claim_id. Synthetic hackathon data loaded from the claims_ingest volume.",
)
def gold_claim_summary():
    claims = spark.read.table("silver_claims").alias("c")
    members = spark.read.table("silver_members").alias("m")
    providers = spark.read.table("silver_providers").alias("p")
    payments = spark.read.table("silver_claim_payment_agg").alias("y")

    joined = (
        claims
        .join(members, F.col("c.member_id") == F.col("m.member_id"), "inner")
        .join(providers, F.col("c.provider_id") == F.col("p.provider_id"), "inner")
        .join(payments, F.col("c.claim_id") == F.col("y.claim_id"), "left")
    )

    return joined.select(
        F.col("c.claim_id").alias("claim_id"),
        F.col("c.member_id").alias("member_id"),
        F.col("c.policy_id").alias("policy_id"),
        F.col("c.benefit_type").alias("benefit_type"),
        F.col("m.age_band").alias("member_age_band"),
        F.col("m.member_status").alias("member_status"),
        F.col("m.region").alias("region"),
        F.col("c.provider_id").alias("provider_id"),
        F.col("p.provider_name").alias("provider_name"),
        F.col("c.claim_category").alias("claim_category"),
        F.col("c.claim_status").alias("claim_status"),
        F.col("c.service_date").alias("service_date"),
        F.col("c.received_date").alias("received_date"),
        F.col("c.decision_date").alias("decision_date"),
        F.col("y.payment_date").alias("payment_date"),
        F.datediff(F.col("c.decision_date"), F.col("c.received_date")).cast("double").alias("days_to_decision"),
        F.when(F.col("y.payment_count") > 0, F.datediff(F.col("y.payment_date"), F.col("c.received_date")))
        .cast("double")
        .alias("days_to_payment"),
        F.col("c.submitted_amount").alias("submitted_amount"),
        F.col("c.approved_amount").alias("approved_amount"),
        F.col("c.adjustment_amount").alias("adjustment_amount"),
        F.col("y.paid_amount").alias("paid_amount"),
        F.col("y.payment_count").alias("payment_count"),
        F.col("m.coverage_start").alias("coverage_start"),
        F.col("m.coverage_end").alias("coverage_end"),
        F.col("m.annual_benefit_limit").alias("annual_benefit_limit"),
    )
