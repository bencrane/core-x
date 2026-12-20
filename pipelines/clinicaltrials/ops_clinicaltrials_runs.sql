CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.clinicaltrials_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    table_name     text,
    dataset_uri    text,
    snapshot_date  text,
    pages_done     integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ct_runs_table_idx       ON ops.clinicaltrials_runs (table_name);
CREATE INDEX IF NOT EXISTS ct_runs_status_idx      ON ops.clinicaltrials_runs (status);
CREATE INDEX IF NOT EXISTS ct_runs_recorded_at_idx ON ops.clinicaltrials_runs (recorded_at DESC);
