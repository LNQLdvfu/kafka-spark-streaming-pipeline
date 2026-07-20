CREATE TABLE IF NOT EXISTS revenue_by_window (
    window_start   TIMESTAMP NOT NULL,
    window_end     TIMESTAMP NOT NULL,
    region         VARCHAR(50) NOT NULL,
    total_revenue  NUMERIC(12, 2) NOT NULL,
    txn_count      INTEGER NOT NULL,
    updated_at     TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (window_start, region)   -- key để UPSERT idempotent
);

CREATE INDEX IF NOT EXISTS idx_revenue_region ON revenue_by_window (region);
CREATE INDEX IF NOT EXISTS idx_revenue_window_start ON revenue_by_window (window_start DESC);

CREATE TABLE IF NOT EXISTS revenue_staging (
    window_start   TIMESTAMP,
    window_end     TIMESTAMP,
    region         VARCHAR(50),
    total_revenue  NUMERIC(12, 2),
    txn_count      INTEGER
);