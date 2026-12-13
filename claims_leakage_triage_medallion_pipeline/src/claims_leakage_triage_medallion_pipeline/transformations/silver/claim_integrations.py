"""Silver layer (part 2): claim-level integration of the cleaned sources.

- Exact-duplicate identification: claims sharing member, provider, service
  date, category, and submitted amount are grouped and mapped with
  traceability back to the source claim records
- Payment aggregation per claim (payment_count, paid_amount, payment_date)
  without inflating totals
- Event counts per claim: denials, appeals, complaints, doc requests
- Quarantined events that reference unknown claims
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_duplicate_groups",
    comment="Possible duplicate claim groups: claims sharing member_id, provider_id, service_date, claim_category, and submitted_amount (exact-fact match). Group ids are assigned deterministically in claim order.",
)
def silver_duplicate_groups():
    claims = spark.read.table("silver_claims")
    groups = (
        claims.groupBy("member_id", "provider_id", "service_date", "claim_category", "submitted_amount")
        .agg(
            F.count("*").alias("claim_count"),
            F.min("claim_id").alias("first_claim_id"),
        )
        .filter(F.col("claim_count") > 1)
    )
    ranked = groups.withColumn(
        "duplicate_group_id",
        F.concat(
            F.lit("DUP-G"),
            F.lpad(
                F.row_number().over(Window.orderBy("first_claim_id")).cast("string"),
                3,
                "0",
            ),
        ),
    )
    return ranked.select(
        "duplicate_group_id",
        "member_id",
        "provider_id",
        "service_date",
        "claim_category",
        "submitted_amount",
        "claim_count",
    )


@dp.materialized_view(
    name="silver_duplicate_claim_map",
    comment="Traceability map from each duplicate-flagged claim to its duplicate group id.",
)
def silver_duplicate_claim_map():
    claims = spark.read.table("silver_claims").alias("c")
    groups = spark.read.table("silver_duplicate_groups").drop("claim_count").alias("g")
    return claims.join(
        groups,
        ["member_id", "provider_id", "service_date", "claim_category", "submitted_amount"],
        "inner",
    ).select(
        F.col("c.claim_id").alias("claim_id"),
        F.col("g.duplicate_group_id").alias("duplicate_group_id"),
    )


@dp.materialized_view(
    name="silver_claim_payment_agg",
    comment="Payment aggregation per claim: transaction count, total paid amount, and last payment date. Claims without payments get zero count and zero paid. Double payments appear as multiple transactions per claim.",
)
def silver_claim_payment_agg():
    claims = spark.read.table("silver_claims").select("claim_id")
    payments = spark.read.table("silver_payments")
    agg = payments.groupBy("claim_id").agg(
        F.count("*").alias("payment_count"),
        F.round(F.sum("payment_amount"), 2).alias("paid_amount"),
        F.max("payment_date").alias("payment_date"),
    )
    return claims.join(agg, "claim_id", "left").select(
        "claim_id",
        F.coalesce(F.col("payment_count"), F.lit(0)).cast("long").alias("payment_count"),
        F.coalesce(F.col("paid_amount"), F.lit(0.0)).cast("double").alias("paid_amount"),
        "payment_date",
    )


@dp.materialized_view(
    name="silver_claim_event_counts",
    comment="Event counts per claim: denial, appeal, complaint, and documentation-request totals joined from the typed event sources without inflating claim totals.",
)
def silver_claim_event_counts():
    claims = spark.read.table("silver_claims").select("claim_id")

    def count_events(source, column):
        return (
            spark.read.table(source)
            .join(claims, "claim_id", "inner")
            .groupBy("claim_id")
            .agg(F.count("*").alias(column))
        )

    denials = count_events("silver_denials", "denial_count")
    appeals = count_events("silver_appeals", "appeal_count")
    complaints = count_events("silver_complaints", "complaint_count")
    doc_requests = count_events("silver_doc_requests", "doc_request_count")

    joined = (
        claims
        .join(denials, "claim_id", "left")
        .join(appeals, "claim_id", "left")
        .join(complaints, "claim_id", "left")
        .join(doc_requests, "claim_id", "left")
    )
    return joined.select(
        "claim_id",
        F.coalesce(F.col("denial_count"), F.lit(0)).cast("long").alias("denial_count"),
        F.coalesce(F.col("appeal_count"), F.lit(0)).cast("long").alias("appeal_count"),
        F.coalesce(F.col("complaint_count"), F.lit(0)).cast("long").alias("complaint_count"),
        F.coalesce(F.col("doc_request_count"), F.lit(0)).cast("long").alias("doc_request_count"),
    )


@dp.materialized_view(
    name="silver_events_quarantine",
    comment="Event records quarantined because they reference a claim_id that is not present in silver_claims (or the claim was itself quarantined). Documented for traceability; excluded from all downstream aggregations.",
)
def silver_events_quarantine():
    claims = spark.read.table("silver_claims").select("claim_id")

    def unknown_events(source, event_type):
        events = spark.read.table(source)
        id_cols = [c for c in events.columns if c.endswith("_id") and c != "claim_id" and c != "member_id"]
        id_expr = F.col(id_cols[0]) if id_cols else F.col("claim_id")
        return (
            events.join(claims, "claim_id", "left_anti")
            .select(id_expr.alias("event_id"), "claim_id", F.lit(event_type).alias("event_type"))
        )

    return unknown_events("silver_payments", "payment").unionByName(
        unknown_events("silver_denials", "denial")
    ).unionByName(
        unknown_events("silver_appeals", "appeal")
    ).unionByName(
        unknown_events("silver_complaints", "complaint")
    ).unionByName(
        unknown_events("silver_doc_requests", "doc_request")
    ).unionByName(
        unknown_events("silver_review_queue", "review_queue")
    )
