"""Idempotent Bronze event-envelope ingestion for batch and Structured Streaming.

Raw payloads are preserved as JSON. Learning-credit and completion policy is not inferred here.
"""
from __future__ import annotations

import json
import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

LOGGER = logging.getLogger(__name__)

ENVELOPE_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("source_system", StringType(), False),
    StructField("source_object", StringType(), False),
    StructField("business_key", StringType(), True),
    StructField("operation_type", StringType(), False),
    StructField("source_sequence", StringType(), True),
    StructField("source_updated_at", TimestampType(), True),
    StructField("payload", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("source_file", StringType(), True),
    StructField("ingested_at", TimestampType(), False),
])

def _required(value: str, name: str) -> str:
    if not value or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value.strip()

def canonical_json(value: dict) -> str:
    """Stable JSON serialization used in tests and deterministic fingerprints."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)

def add_envelope(
    df: DataFrame,
    *,
    source_system: str,
    source_object: str,
    business_key: str,
    batch_id: str,
    operation_type: str = "UPSERT",
    source_sequence_column: str | None = None,
    source_updated_at_column: str | None = None,
    source_file_column: str | None = None,
) -> DataFrame:
    """Convert source rows into immutable event envelopes with deterministic SHA-256 IDs."""
    source_system = _required(source_system, "source_system").upper()
    source_object = _required(source_object, "source_object")
    batch_id = _required(batch_id, "batch_id")
    operation_type = _required(operation_type, "operation_type").upper()

    if business_key not in df.columns:
        raise ValueError(f"Business key column not found: {business_key}")
    for optional_column in (source_sequence_column, source_updated_at_column, source_file_column):
        if optional_column and optional_column not in df.columns:
            raise ValueError(f"Configured source column not found: {optional_column}")

    payload = F.to_json(
        F.struct(*[F.col(c) for c in df.columns]),
        options={"ignoreNullFields": "false"},
    )
    prepared = df.withColumn("_payload_json", payload)
    key = F.col(business_key).cast("string")
    sequence = (
        F.col(source_sequence_column).cast("string")
        if source_sequence_column else F.lit("")
    )
    updated = (
        F.col(source_updated_at_column).cast("string")
        if source_updated_at_column else F.lit("")
    )
    fingerprint = F.sha2(F.concat_ws(
        "||",
        F.lit(source_system),
        F.lit(source_object),
        F.coalesce(key, F.lit("")),
        F.lit(operation_type),
        F.coalesce(sequence, F.lit("")),
        F.coalesce(updated, F.lit("")),
        F.col("_payload_json"),
    ), 256)

    return prepared.select(
        fingerprint.alias("event_id"),
        F.lit(source_system).alias("source_system"),
        F.lit(source_object).alias("source_object"),
        key.alias("business_key"),
        F.lit(operation_type).alias("operation_type"),
        (F.col(source_sequence_column).cast("string") if source_sequence_column
         else F.lit(None).cast("string")).alias("source_sequence"),
        (F.col(source_updated_at_column).cast("timestamp") if source_updated_at_column
         else F.lit(None).cast("timestamp")).alias("source_updated_at"),
        F.col("_payload_json").alias("payload"),
        F.lit(batch_id).alias("batch_id"),
        (F.col(source_file_column).cast("string") if source_file_column
         else F.lit(None).cast("string")).alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )

def merge_events(spark: SparkSession, events: DataFrame, target_table: str) -> int:
    """Idempotently insert unseen event IDs into an existing Delta table."""
    target_table = _required(target_table, "target_table")
    required = {field.name for field in ENVELOPE_SCHEMA.fields}
    missing = required.difference(events.columns)
    if missing:
        raise ValueError(f"Event envelope missing columns: {sorted(missing)}")
    invalid = events.filter(F.col("event_id").isNull() | (F.length("event_id") != 64))
    if invalid.limit(1).count():
        raise ValueError("Invalid event_id; expected non-null SHA-256 hex")
    if not spark.catalog.tableExists(target_table):
        raise ValueError(f"Target table does not exist: {target_table}")
    if spark.catalog.getTable(target_table).tableType.upper() == "VIEW":
        raise ValueError(f"Target must be a Delta table, not a view: {target_table}")

    deduped = events.dropDuplicates(["event_id"])
    incoming_count = deduped.count()
    target = DeltaTable.forName(spark, target_table)
    (target.alias("t")
        .merge(deduped.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute())
    return incoming_count

def ingest_batch(
    spark: SparkSession,
    source_df: DataFrame,
    *,
    source_system: str,
    source_object: str,
    business_key: str,
    batch_id: str,
    target_table: str,
    source_updated_at_column: str | None = None,
    source_file_column: str | None = None,
) -> int:
    """Batch entry point. Caller owns extraction, source watermark and batch ID."""
    if source_df.limit(1).count() == 0:
        LOGGER.info("No source rows; skipping batch %s", batch_id)
        return 0
    events = add_envelope(
        source_df,
        source_system=source_system,
        source_object=source_object,
        business_key=business_key,
        batch_id=batch_id,
        source_updated_at_column=source_updated_at_column,
        source_file_column=source_file_column,
    )
    return merge_events(spark, events, target_table)

def foreach_batch_handler(
    target_table: str,
    source_system: str,
    source_object: str,
    business_key: str,
):
    """Create a foreachBatch callback; configure a durable checkpointLocation on the query."""
    def write_batch(batch_df: DataFrame, batch_number: int) -> None:
        if batch_df.limit(1).count() == 0:
            return
        events = add_envelope(
            batch_df,
            source_system=source_system,
            source_object=source_object,
            business_key=business_key,
            batch_id=f"stream-{batch_number}",
        )
        merge_events(batch_df.sparkSession, events, target_table)
    return write_batch
