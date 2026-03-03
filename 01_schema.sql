-- ─────────────────────────────────────────────────────────────────────────────
-- Market Data Schema
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS market_data (
    id              BIGSERIAL PRIMARY KEY,
    instrument_id   VARCHAR(20)     NOT NULL,
    price           NUMERIC(18, 6)  NOT NULL,
    volume          NUMERIC(18, 6)  NOT NULL,
    ts              TIMESTAMPTZ     NOT NULL,

    -- Derived / enriched columns written by the ETL
    vwap            NUMERIC(18, 6),
    is_outlier      BOOLEAN         NOT NULL DEFAULT FALSE,

    -- Audit
    ingested_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Integrity: no duplicate (timestamp, instrument) combinations
    CONSTRAINT uq_instrument_ts UNIQUE (instrument_id, ts)
);

-- Index to speed up VWAP / outlier queries
CREATE INDEX IF NOT EXISTS idx_market_data_instrument
    ON market_data (instrument_id, ts DESC);


-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline run log (structured QC reporting)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id                  BIGSERIAL PRIMARY KEY,
    run_at              TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    records_extracted   INT             NOT NULL DEFAULT 0,
    records_validated   INT             NOT NULL DEFAULT 0,
    records_dropped     INT             NOT NULL DEFAULT 0,
    records_inserted    INT             NOT NULL DEFAULT 0,
    records_skipped_dup INT             NOT NULL DEFAULT 0,
    outliers_flagged    INT             NOT NULL DEFAULT 0,
    execution_ms        NUMERIC(10, 2),
    status              VARCHAR(20)     NOT NULL DEFAULT 'success',  -- success | partial | failed
    error_message       TEXT
);
