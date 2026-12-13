"""Gold layer: claim-level risk and review workflow (one row per claim).

Recomputes all leakage and litigation indicators from the silver source facts,
using the illustrative rule weights from the project blueprint (documented in
the table comments):

- Leakage score (0-100): possible duplicate 30, benefit limit exceeded 25,
  unusual amount (submitted > 5x category baseline) 20, eligibility exception
  (service outside coverage dates or member not Active) 15, payment-pattern
  anomaly (single payment differs from approved by >5%) 10.
- Litigation score (0-100): multiple appeals (>=2) 30, repeated denials (>=2)
  25, processing delay (days_to_decision > 30) 20, multiple complaints (>=2) 15,
  prior dispute history 10.
- Priority band from combined score: Critical >=140, High 100-139,
  Medium 60-99, Low 30-59, Not Flagged <30.
- Benefit-limit flag: cumulative paid per member per benefit YEAR (calendar
  year of service date) exceeds the annual limit.
- days_waiting_for_review measured to fixed as-of date 2026-06-01.

A flagged claim is an investigation lead, not proof of fraud.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

AS_OF_DATE = "2026-06-01"

# Category baseline amounts used for the unusual-amount rule (blueprint reference values)
CATEGORY_BASE = (
    F.when(F.col("s.benefit_type") == "Health", F.lit(1200.0))
    .when(F.col("s.benefit_type") == "Auto", F.lit(3500.0))
    .when(F.col("s.benefit_type") == "Property", F.lit(5000.0))
    .when(F.col("s.benefit_type") == "Life", F.lit(25000.0))
    .when(F.col("s.benefit_type") == "Disability", F.lit(6000.0))
)


@dp.materialized_view(
    name="gold_claim_risk",
    comment="Claim-level risk and workflow Gold table: one row per claim with leakage and litigation-triage scores, priority band, reason codes, indicator flags, recommended action, and review workflow state. Joins 1:1 to gold_claim_summary on claim_id. Synthetic hackathon data loaded from the claims_ingest volume.",
)
def gold_claim_risk():
    summary = spark.read.table("gold_claim_summary").alias("s")
    event_counts = spark.read.table("silver_claim_event_counts").alias("e")
    duplicate_map = spark.read.table("silver_duplicate_claim_map").alias("d")
    claim_facts = spark.read.table("silver_claims").alias("k")
    review_queue = spark.read.table("silver_review_queue").alias("q")

    joined = (
        summary
        .join(event_counts, F.col("s.claim_id") == F.col("e.claim_id"), "left")
        .join(duplicate_map, F.col("s.claim_id") == F.col("d.claim_id"), "left")
        .join(claim_facts, F.col("s.claim_id") == F.col("k.claim_id"), "left")
        .join(review_queue, F.col("s.claim_id") == F.col("q.claim_id"), "left")
    )

    # Cumulative paid per member per benefit YEAR (calendar year of service date)
    benefit_year = Window.partitionBy(F.col("s.member_id"), F.year(F.col("s.service_date"))).orderBy(
        F.col("s.service_date"), F.col("s.claim_id")
    ).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    cum_paid_after = F.sum(F.col("s.paid_amount")).over(benefit_year)

    # Denial/appeal/complaint/doc counts from event sources
    denial_count = F.coalesce(F.col("e.denial_count"), F.lit(0)).cast("long")
    appeal_count = F.coalesce(F.col("e.appeal_count"), F.lit(0)).cast("long")
    complaint_count = F.coalesce(F.col("e.complaint_count"), F.lit(0)).cast("long")
    doc_request_count = F.coalesce(F.col("e.doc_request_count"), F.lit(0)).cast("long")

    # Leakage indicators
    duplicate_group_id = F.coalesce(F.col("k.duplicate_group_id"), F.col("d.duplicate_group_id"))
    duplicate_flag = duplicate_group_id.isNotNull() | (F.col("s.payment_count") > 1)
    benefit_limit_exceeded_flag = cum_paid_after > F.col("s.annual_benefit_limit")
    benefit_utilization_pct = F.round(F.least(cum_paid_after / F.col("s.annual_benefit_limit") * 100, F.lit(999.9)), 1)
    eligibility_exception_flag = (
        (F.col("s.service_date") < F.col("s.coverage_start"))
        | (F.col("s.service_date") > F.col("s.coverage_end"))
        | (F.col("s.member_status") != "Active")
    )
    unusual_amount_flag = F.col("s.submitted_amount") > (F.lit(5.0) * CATEGORY_BASE)
    payment_pattern_flag = (
        (F.col("s.payment_count") == 1)
        & (F.col("s.paid_amount") > 0)
        & (F.col("s.approved_amount").isNotNull())
        & (F.col("s.approved_amount") != 0)
        & ((F.col("s.paid_amount") - F.col("s.approved_amount")) / F.col("s.approved_amount") > 0.05)
    )

    # Litigation indicators
    repeated_denials_flag = denial_count >= 2
    multiple_appeals_flag = appeal_count >= 2
    processing_delay_flag = F.col("s.days_to_decision") > 30
    multiple_complaints_flag = complaint_count >= 2
    prior_dispute_flag = F.coalesce(F.col("k.prior_dispute_flag"), F.lit(False))

    leakage_score = (
        F.when(duplicate_flag, F.lit(30)).otherwise(F.lit(0))
        + F.when(benefit_limit_exceeded_flag, F.lit(25)).otherwise(F.lit(0))
        + F.when(unusual_amount_flag, F.lit(20)).otherwise(F.lit(0))
        + F.when(eligibility_exception_flag, F.lit(15)).otherwise(F.lit(0))
        + F.when(payment_pattern_flag, F.lit(10)).otherwise(F.lit(0))
    ).cast("long")
    litigation_score = (
        F.when(multiple_appeals_flag, F.lit(30)).otherwise(F.lit(0))
        + F.when(repeated_denials_flag, F.lit(25)).otherwise(F.lit(0))
        + F.when(processing_delay_flag, F.lit(20)).otherwise(F.lit(0))
        + F.when(multiple_complaints_flag, F.lit(15)).otherwise(F.lit(0))
        + F.when(prior_dispute_flag, F.lit(10)).otherwise(F.lit(0))
    ).cast("long")

    total_score = leakage_score + litigation_score
    priority_band = (
        F.when(total_score >= 140, F.lit("Critical"))
        .when(total_score >= 100, F.lit("High"))
        .when(total_score >= 60, F.lit("Medium"))
        .when(total_score >= 30, F.lit("Low"))
        .otherwise(F.lit("Not Flagged"))
    )

    reason_codes = F.array_compact(
        F.array(
            F.when(duplicate_flag, F.lit("POSSIBLE_DUPLICATE")),
            F.when(benefit_limit_exceeded_flag, F.lit("BENEFIT_LIMIT_REVIEW")),
            F.when(unusual_amount_flag, F.lit("UNUSUAL_AMOUNT")),
            F.when(eligibility_exception_flag, F.lit("ELIGIBILITY_REVIEW")),
            F.when(payment_pattern_flag, F.lit("PAYMENT_PATTERN_REVIEW")),
            F.when(multiple_appeals_flag, F.lit("MULTIPLE_APPEALS")),
            F.when(repeated_denials_flag, F.lit("REPEATED_DENIALS")),
            F.when(processing_delay_flag, F.lit("PROCESSING_DELAY")),
            F.when(multiple_complaints_flag, F.lit("MULTIPLE_COMPLAINTS")),
            F.when(prior_dispute_flag, F.lit("PRIOR_DISPUTE_HISTORY")),
        )
    )
    reason_codes_str = F.when(F.size(reason_codes) > 0, F.array_join(reason_codes, "; ")).otherwise(
        F.lit("NO_INDICATORS")
    )

    recommended_action = (
        F.when(duplicate_flag, F.lit("Review related claim and payment records to confirm whether a duplicate submission or duplicate payment occurred."))
        .when(benefit_limit_exceeded_flag, F.lit("Verify cumulative paid amounts against the applicable annual benefit limit and recover any overpayment."))
        .when(eligibility_exception_flag, F.lit("Confirm member and coverage status as of the service date before finalizing payment."))
        .when(unusual_amount_flag, F.lit("Compare claim amount against peer claims in the same category and request supporting documentation."))
        .when(payment_pattern_flag, F.lit("Reconcile the issued payment against the adjudicated approved amount."))
        .when(multiple_appeals_flag | repeated_denials_flag, F.lit("Route to claims specialist for decision-consistency and communication review."))
        .when(processing_delay_flag, F.lit("Escalate for processing-time review against service targets and communicate status to the member."))
        .when(multiple_complaints_flag, F.lit("Assign to member-relations team to review complaint history and service experience."))
        .when(prior_dispute_flag, F.lit("Include prior dispute context in the review per governance policy."))
        .otherwise(F.lit("No indicators triggered; routine processing."))
    )

    # Review workflow (flagged = Critical/High/Medium); state comes from the review-queue source extract
    review_status = F.coalesce(F.col("q.review_status"), F.lit("Not Flagged"))
    assigned_to = F.col("q.assigned_to")
    flagged_date = F.col("q.flagged_date")
    days_waiting_for_review = (
        F.when(
            review_status.isin("Pending", "In Progress"),
            F.greatest(F.datediff(F.to_date(F.lit(AS_OF_DATE)), flagged_date), F.lit(0)),
        )
        .cast("double")
    )

    return joined.select(
        F.col("s.claim_id").alias("claim_id"),
        leakage_score.alias("leakage_score"),
        litigation_score.alias("litigation_score"),
        priority_band.alias("priority_band"),
        reason_codes_str.alias("reason_codes"),
        recommended_action.alias("recommended_action"),
        duplicate_flag.alias("duplicate_flag"),
        duplicate_group_id.alias("duplicate_group_id"),
        benefit_limit_exceeded_flag.alias("benefit_limit_exceeded_flag"),
        benefit_utilization_pct.cast("double").alias("benefit_utilization_pct"),
        eligibility_exception_flag.alias("eligibility_exception_flag"),
        unusual_amount_flag.alias("unusual_amount_flag"),
        payment_pattern_flag.alias("payment_pattern_flag"),
        denial_count.alias("denial_count"),
        appeal_count.alias("appeal_count"),
        complaint_count.alias("complaint_count"),
        doc_request_count.alias("doc_request_count"),
        repeated_denials_flag.alias("repeated_denials_flag"),
        multiple_appeals_flag.alias("multiple_appeals_flag"),
        processing_delay_flag.alias("processing_delay_flag"),
        multiple_complaints_flag.alias("multiple_complaints_flag"),
        prior_dispute_flag.alias("prior_dispute_flag"),
        review_status.alias("review_status"),
        assigned_to.alias("assigned_to"),
        flagged_date.alias("flagged_date"),
        days_waiting_for_review.alias("days_waiting_for_review"),
    )
