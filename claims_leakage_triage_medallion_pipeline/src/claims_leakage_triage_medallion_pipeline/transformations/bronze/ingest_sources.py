"""Bronze layer: raw ingestion of the synthetic insurance source files.

Reads each raw source CSV from the claims ingestion volume (path supplied by the
pipeline configuration key claims.ingest_volume, set from bundle variables) and
lands it as a bronze table with minimal transformation: values are kept exactly
as received (raw strings), with the source file name and ingestion timestamp
added for traceability. Batch/one-shot processing - no streaming.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

INGEST_VOLUME = spark.conf.get("claims.ingest_volume")


def _raw_csv(filename):
    """Read one raw source CSV as received (strings), with source-file and ingestion metadata."""
    return (
        spark.read.format("csv")
        .option("header", "true")
        .load(f"{INGEST_VOLUME}/{filename}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.materialized_view(
    name="bronze_members",
    comment="Raw member source records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_members():
    return _raw_csv("members.csv")


@dp.materialized_view(
    name="bronze_policies",
    comment="Raw policy source records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_policies():
    return _raw_csv("policies.csv")


@dp.materialized_view(
    name="bronze_providers",
    comment="Raw provider reference records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_providers():
    return _raw_csv("providers.csv")


@dp.materialized_view(
    name="bronze_claims",
    comment="Raw claim source records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_claims():
    return _raw_csv("claims.csv")


@dp.materialized_view(
    name="bronze_payments",
    comment="Raw payment transaction records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_payments():
    return _raw_csv("payments.csv")


@dp.materialized_view(
    name="bronze_denials",
    comment="Raw denial event records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_denials():
    return _raw_csv("denials.csv")


@dp.materialized_view(
    name="bronze_appeals",
    comment="Raw appeal event records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_appeals():
    return _raw_csv("appeals.csv")


@dp.materialized_view(
    name="bronze_complaints",
    comment="Raw complaint event records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_complaints():
    return _raw_csv("complaints.csv")


@dp.materialized_view(
    name="bronze_doc_requests",
    comment="Raw documentation-request event records as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_doc_requests():
    return _raw_csv("doc_requests.csv")


@dp.materialized_view(
    name="bronze_review_queue",
    comment="Raw operational review-queue extract as received from the claims_ingest volume (raw strings, with _source_file and _ingested_at metadata).",
)
def bronze_review_queue():
    return _raw_csv("review_queue.csv")
