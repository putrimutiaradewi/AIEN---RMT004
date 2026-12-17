CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
 run_id TEXT PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ,
 status TEXT NOT NULL CHECK(status IN ('RUNNING','SUCCESS','FAILED')),
 input_path TEXT NOT NULL, records_read BIGINT NOT NULL DEFAULT 0,
 records_accepted BIGINT NOT NULL DEFAULT 0, records_rejected BIGINT NOT NULL DEFAULT 0,
 error TEXT
);
CREATE TABLE IF NOT EXISTS ops.pipeline_tasks (
 task_id BIGSERIAL PRIMARY KEY, run_id TEXT NOT NULL REFERENCES ops.pipeline_runs(run_id),
 task_name TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ,
 status TEXT NOT NULL, records_read BIGINT NOT NULL DEFAULT 0, records_accepted BIGINT NOT NULL DEFAULT 0,
 records_rejected BIGINT NOT NULL DEFAULT 0, error TEXT
);
CREATE TABLE IF NOT EXISTS ops.quality_checks (
 check_id BIGSERIAL PRIMARY KEY, run_id TEXT NOT NULL REFERENCES ops.pipeline_runs(run_id),
 layer TEXT NOT NULL, check_name TEXT NOT NULL, passed BOOLEAN NOT NULL,
 observed_value TEXT, expected_value TEXT, details JSONB, checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ops_tasks_run ON ops.pipeline_tasks(run_id);
CREATE INDEX IF NOT EXISTS idx_ops_checks_run ON ops.quality_checks(run_id);
-- Traceability: current/last pipeline stage and the orchestrator run that produced this pipeline run.
ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS current_stage TEXT;
ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS airflow_dag_id TEXT;
ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS airflow_run_id TEXT;
CREATE INDEX IF NOT EXISTS idx_ops_runs_airflow ON ops.pipeline_runs(airflow_run_id);
