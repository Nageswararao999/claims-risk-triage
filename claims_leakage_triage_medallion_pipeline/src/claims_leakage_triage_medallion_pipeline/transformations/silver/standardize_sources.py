"""Silver layer (part 1): cleaned, typed, standardized versions of each source.

- Identifiers trimmed; statuses and coded values standardized
- Dates and amounts typed
- Member/policy/provider references validated with documented quarantine
- Event-level sources (payments, denials, appeals, complaints, doc requests)
  and the operational review queue typed for downstream joining
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_members",
    comment="Cleaned member dimension: standardized identifiers and statuses, typed coverage dates and annual benefit limit, prior-dispute flag.",
)
def silver_members():
    return spark.read.table("bronze_members").select(
        F.trim("member_id").alias("member_id"),
        F.trim("policy_id").alias("policy_id"),
        F.trim("benefit_type").alias("benefit_type"),
        F.trim("age_band").alias("age_band"),
        F.trim("member_status").alias("member_status"),
        F.trim("region").alias("region"),
        F.to_timestamp("coverage_start").alias("coverage_start"),
        F.to_timestamp("coverage_end").alias("coverage_end"),
        F.col("annual_benefit_limit").cast("double").alias("annual_benefit_limit"),
    )


@dp.materialized_view(
    name="silver_policies",
    comment="Cleaned policy dimension: one policy per member with benefit type, coverage dates, and annual benefit limit.",
)
def silver_policies():
    return spark.read.table("bronze_policies").select(
        F.trim("policy_id").alias("policy_id"),
        F.trim("member_id").alias("member_id"),
        F.trim("benefit_type").alias("benefit_type"),
        F.to_timestamp("coverage_start").alias("coverage_start"),
        F.to_timestamp("coverage_end").alias("coverage_end"),
        F.col("annual_benefit_limit").cast("double").alias("annual_benefit_limit"),
    )


@dp.materialized_view(
    name="silver_providers",
    comment="Cleaned provider reference: one row per provider.",
)
def silver_providers():
    return spark.read.table("bronze_providers").select(
        F.trim("provider_id").alias("provider_id"),
        F.trim("provider_name").alias("provider_name"),
    )


@dp.temporary_view(name="typed_claims")
def typed_claims():
    """Claims with standardized types - shared input for validation and quarantine."""
    return spark.read.table("bronze_claims").select(
        F.trim("claim_id").alias("claim_id"),
        F.trim("member_id").alias("member_id"),
        F.trim("policy_id").alias("policy_id"),
        F.trim("provider_id").alias("provider_id"),
        F.trim("benefit_type").alias("benefit_type"),
        F.trim("claim_category").alias("claim_category"),
        F.to_timestamp("service_date").alias("service_date"),
        F.to_timestamp("received_date").alias("received_date"),
        F.to_timestamp("decision_date").alias("decision_date"),
        F.trim("claim_status").alias("claim_status"),
        F.col("submitted_amount").cast("double").alias("submitted_amount"),
        F.col("approved_amount").cast("double").alias("approved_amount"),
        F.col("adjustment_amount").cast("double").alias("adjustment_amount"),
        F.col("prior_dispute_flag").cast("boolean").alias("prior_dispute_flag"),
        F.trim("duplicate_group_id").alias("duplicate_group_id"),
    )


@dp.materialized_view(
    name="silver_claims_quarantine",
    comment="Claims quarantined for invalid references (unknown member_id, policy_id, or provider_id), with failure reasons documented. Quarantined claims are excluded from silver_claims and from all Gold outputs.",
)
def silver_claims_quarantine():
    claims = spark.read.table("typed_claims").alias("c")
    members = (
        spark.read.table("silver_members")
        .select(F.col("member_id").alias("ref_member_id"), F.lit(True).alias("member_ok"))
        .alias("m")
    )
    policies = (
        spark.read.table("silver_policies")
        .select(F.col("policy_id").alias("ref_policy_id"), F.lit(True).alias("policy_ok"))
        .alias("p")
    )
    providers = (
        spark.read.table("silver_providers")
        .select(F.col("provider_id").alias("ref_provider_id"), F.lit(True).alias("provider_ok"))
        .alias("v")
    )
    joined = (
        claims
        .join(members, F.col("c.member_id") == F.col("m.ref_member_id"), "left")
        .join(policies, F.col("c.policy_id") == F.col("p.ref_policy_id"), "left")
        .join(providers, F.col("c.provider_id") == F.col("v.ref_provider_id"), "left")
    )
    reasons = F.array_compact(
        F.array(
            F.when(~F.coalesce(F.col("member_ok"), F.lit(False)), F.lit("unknown member_id")),
            F.when(~F.coalesce(F.col("policy_ok"), F.lit(False)), F.lit("unknown policy_id")),
            F.when(~F.coalesce(F.col("provider_ok"), F.lit(False)), F.lit("unknown provider_id")),
        )
    )
    return (
        joined.withColumn("quarantine_reason", F.array_join(reasons, "; "))
        .filter(F.size(reasons) > 0)
        .select(
            "claim_id",
            "member_id",
            "policy_id",
            "provider_id",
            "claim_status",
            "service_date",
            "quarantine_reason",
        )
    )


@dp.materialized_view(
    name="silver_claims",
    comment="Validated claims: one typed row per claim with standardized statuses, dates, and amounts. Claims with invalid member/policy/provider references are excluded (see silver_claims_quarantine).",
)
def silver_claims():
    quarantine = spark.read.table("silver_claims_quarantine").select("claim_id")
    return spark.read.table("typed_claims").join(quarantine, "claim_id", "left_anti")


@dp.materialized_view(
    name="silver_payments",
    comment="Typed payment transactions: one row per payment event. Multiple rows per claim_id indicate possible duplicate payments.",
)
def silver_payments():
    return spark.read.table("bronze_payments").select(
        F.trim("payment_id").alias("payment_id"),
        F.trim("claim_id").alias("claim_id"),
        F.trim("payee_provider_id").alias("payee_provider_id"),
        F.col("payment_amount").cast("double").alias("payment_amount"),
        F.to_timestamp("payment_date").alias("payment_date"),
        F.upper(F.trim("payment_status")).alias("payment_status"),
    )


@dp.materialized_view(
    name="silver_denials",
    comment="Typed denial events: one row per denial with standardized reason codes.",
)
def silver_denials():
    return spark.read.table("bronze_denials").select(
        F.trim("denial_id").alias("denial_id"),
        F.trim("claim_id").alias("claim_id"),
        F.to_timestamp("denial_date").alias("denial_date"),
        F.upper(F.trim("denial_reason")).alias("denial_reason"),
    )


@dp.materialized_view(
    name="silver_appeals",
    comment="Typed appeal events: one row per appeal with standardized outcome values.",
)
def silver_appeals():
    return spark.read.table("bronze_appeals").select(
        F.trim("appeal_id").alias("appeal_id"),
        F.trim("claim_id").alias("claim_id"),
        F.to_timestamp("appeal_date").alias("appeal_date"),
        F.upper(F.trim("appeal_outcome")).alias("appeal_outcome"),
    )


@dp.materialized_view(
    name="silver_complaints",
    comment="Typed complaint events: one row per complaint with category and status.",
)
def silver_complaints():
    return spark.read.table("bronze_complaints").select(
        F.trim("complaint_id").alias("complaint_id"),
        F.trim("claim_id").alias("claim_id"),
        F.trim("member_id").alias("member_id"),
        F.to_timestamp("complaint_date").alias("complaint_date"),
        F.trim("complaint_category").alias("complaint_category"),
        F.upper(F.trim("complaint_status")).alias("complaint_status"),
    )


@dp.materialized_view(
    name="silver_doc_requests",
    comment="Typed documentation-request events: one row per request.",
)
def silver_doc_requests():
    return spark.read.table("bronze_doc_requests").select(
        F.trim("request_id").alias("request_id"),
        F.trim("claim_id").alias("claim_id"),
        F.to_timestamp("request_date").alias("request_date"),
        F.trim("item_requested").alias("item_requested"),
    )


@dp.materialized_view(
    name="silver_review_queue",
    comment="Typed operational review-queue extract: review status, assignee, and flagged date for claims currently in the review workflow.",
)
def silver_review_queue():
    return spark.read.table("bronze_review_queue").select(
        F.trim("claim_id").alias("claim_id"),
        F.trim("review_status").alias("review_status"),
        F.trim("assigned_to").alias("assigned_to"),
        F.to_timestamp("flagged_date").alias("flagged_date"),
    )
