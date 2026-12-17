CREATE SCHEMA IF NOT EXISTS bronze;
CREATE TABLE IF NOT EXISTS bronze.source_records (
 bronze_id BIGSERIAL PRIMARY KEY, source_file TEXT NOT NULL, source_row_number BIGINT NOT NULL,
 source_record_id TEXT, payload JSONB NOT NULL, payload_checksum TEXT NOT NULL,
 ingestion_run_id TEXT NOT NULL, ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 UNIQUE(source_file, source_row_number, payload_checksum)
);
CREATE INDEX IF NOT EXISTS idx_bronze_file ON bronze.source_records(source_file);
CREATE INDEX IF NOT EXISTS idx_bronze_run ON bronze.source_records(ingestion_run_id);
-- Marks which evidence rows belong to the latest source snapshot. Payloads are never updated.
ALTER TABLE bronze.source_records ADD COLUMN IF NOT EXISTS last_seen_run_id TEXT;
CREATE INDEX IF NOT EXISTS idx_bronze_last_seen ON bronze.source_records(last_seen_run_id);