CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.nih_reporter_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    family         text,
    dataset_uri    text,
    files_count    integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS nih_runs_family_idx      ON ops.nih_reporter_runs (family);
CREATE INDEX IF NOT EXISTS nih_runs_status_idx      ON ops.nih_reporter_runs (status);
CREATE INDEX IF NOT EXISTS nih_runs_recorded_at_idx ON ops.nih_reporter_runs (recorded_at DESC);
