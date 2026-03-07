CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id          VARCHAR(36)     NOT NULL,
    source_file     VARCHAR(255)    NOT NULL,
    layer           VARCHAR(10)     NOT NULL,
    attempt         INT             NOT NULL DEFAULT 1,
    status          VARCHAR(10),
    input_count     BIGINT,
    output_count    BIGINT,
    rejected_count  BIGINT,
    rejection_rate  DECIMAL(5,2),
    dq_passed       BOOLEAN,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    duration_sec    INT,
    error_detail    VARCHAR(2000),
    PRIMARY KEY (source_file, layer, attempt)
);

CREATE INDEX idx_pipeline_runs_status
  ON audit.pipeline_runs(status, layer);

CREATE INDEX idx_pipeline_runs_started
  ON audit.pipeline_runs(started_at DESC);