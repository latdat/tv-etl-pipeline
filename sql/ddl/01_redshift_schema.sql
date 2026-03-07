-- ============================================================
-- TV ETL Pipeline V6 — Redshift Serverless DDL
-- Run: psql -h $REDSHIFT_HOST -U admin -d tvdw -p 5439 -f sql/ddl/01_redshift_schema.sql
-- ============================================================

-- ── Schemas ───────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS dm;
CREATE SCHEMA IF NOT EXISTS audit;

-- ── dm.fact_logs ──────────────────────────────────────────────────────────────
-- Source of truth — Silver layer, partitioned by event_date
-- DISTKEY(contract_id): join với rfm_segments thường xuyên
-- SORTKEY(event_date):  query theo ngày là pattern phổ biến nhất
CREATE TABLE IF NOT EXISTS dm.fact_logs (
    elasticsearch_id    VARCHAR(100)    NOT NULL,
    contract_id         VARCHAR(50)     NOT NULL,
    mac_address         VARCHAR(20)     NOT NULL,
    total_duration_sec  BIGINT,
    app_name            VARCHAR(100),
    event_date          DATE            NOT NULL,
    source_file         VARCHAR(255),
    run_id              VARCHAR(36),
    loaded_at           TIMESTAMP,
    year                VARCHAR(4),
    month               VARCHAR(2),
    day                 VARCHAR(2)
)
DISTSTYLE KEY
DISTKEY(contract_id)
SORTKEY(event_date);

-- ── dm.daily_summary ──────────────────────────────────────────────────────────
-- Gold layer — pre-aggregated daily stats per app
-- DISTSTYLE EVEN: không join nhiều, query full scan theo date range
-- SORTKEY(event_date, app_name): filter + group by pattern
CREATE TABLE IF NOT EXISTS dm.daily_summary (
    event_date          DATE            NOT NULL,
    app_name            VARCHAR(100)    NOT NULL,
    session_count       BIGINT,
    unique_contracts    BIGINT,
    total_duration_sec  BIGINT,
    avg_duration_sec    DOUBLE PRECISION,
    max_duration_sec    BIGINT,
    year                VARCHAR(4),
    month               VARCHAR(2)
)
DISTSTYLE EVEN
SORTKEY(event_date, app_name);

-- ── dm.rfm_segments ───────────────────────────────────────────────────────────
-- Gold layer — RFM per contract, full overwrite mỗi ngày
-- DISTKEY(contract_id): join với fact_logs
-- SORTKEY(segment):     filter theo segment thường xuyên
CREATE TABLE IF NOT EXISTS dm.rfm_segments (
    contract_id         VARCHAR(50)     NOT NULL,
    recency             INT,
    frequency           BIGINT,
    monetary            BIGINT,
    segment             VARCHAR(50)
)
DISTSTYLE KEY
DISTKEY(contract_id)
SORTKEY(segment);

-- ── audit.pipeline_runs ───────────────────────────────────────────────────────
-- Composite PK (source_file, layer, attempt) — retry-safe
-- DISTSTYLE ALL: bảng nhỏ, cần query từ mọi node
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id              VARCHAR(36)     NOT NULL,
    source_file         VARCHAR(255)    NOT NULL,
    layer               VARCHAR(10)     NOT NULL,
    attempt             INT             NOT NULL DEFAULT 1,
    status              VARCHAR(10),
    input_count         BIGINT,
    output_count        BIGINT,
    rejected_count      BIGINT,
    rejection_rate      DECIMAL(5,2),
    dq_passed           BOOLEAN,
    started_at          TIMESTAMP,
    finished_at         TIMESTAMP,
    duration_sec        INT,
    error_detail        VARCHAR(2000),
    PRIMARY KEY (source_file, layer, attempt)
)
DISTSTYLE ALL
SORTKEY(started_at);