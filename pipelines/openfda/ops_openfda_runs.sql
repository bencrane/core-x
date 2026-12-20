CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.openfda_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    endpoint       text,
    dataset_uri    text,
    export_date    text,
    partitions     integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS openfda_runs_endpoint_idx    ON ops.openfda_runs (endpoint);
CREATE INDEX IF NOT EXISTS openfda_runs_status_idx      ON ops.openfda_runs (status);
CREATE INDEX IF NOT EXISTS openfda_runs_recorded_at_idx ON ops.openfda_runs (recorded_at DESC);
