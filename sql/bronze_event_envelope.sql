-- Additive, rerunnable event landing table for batch, streaming and CDC envelopes.
-- Does not modify existing source-aligned raw tables.
CREATE TABLE IF NOT EXISTS pwd_ldm_bronze.batch.raw_ingestion_events (
  event_id STRING NOT NULL COMMENT 'Deterministic SHA-256 event fingerprint',
  source_system STRING NOT NULL,
  source_object STRING NOT NULL,
  business_key STRING,
  operation_type STRING NOT NULL,
  source_sequence STRING COMMENT 'Source LSN/sequence/version when available',
  source_updated_at TIMESTAMP,
  payload STRING NOT NULL COMMENT 'Original row serialized as JSON',
  batch_id STRING NOT NULL,
  source_file STRING,
  ingested_at TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
