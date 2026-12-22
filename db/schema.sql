CREATE TABLE IF NOT EXISTS raw_logs_processed (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL UNIQUE,
    timestamp TIMESTAMP NOT NULL,
    service VARCHAR(100) NOT NULL,
    level VARCHAR(20) NOT NULL,
    message TEXT,
    is_failure BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_logs_service_ts
    ON raw_logs_processed (service, timestamp);

CREATE INDEX IF NOT EXISTS idx_logs_failure
    ON raw_logs_processed (is_failure);


CREATE TABLE IF NOT EXISTS service_health_metrics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    service VARCHAR(100) NOT NULL,
    total_logs INTEGER NOT NULL,
    failure_count INTEGER NOT NULL,
    CONSTRAINT uq_service_metric_window
        UNIQUE (service, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_metrics_service_window
    ON service_health_metrics (service, window_start);


CREATE TABLE IF NOT EXISTS pipeline_runs (
    id SERIAL PRIMARY KEY,
    dag_run_id TEXT NOT NULL UNIQUE,
    run_ts TIMESTAMP NOT NULL,
    files_processed INTEGER,
    status VARCHAR(20)
);


-- Temporary processing area for Spark batch runs
CREATE TABLE IF NOT EXISTS raw_logs_staging (
    run_id VARCHAR(36) NOT NULL,
    event_id VARCHAR(64) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    service VARCHAR(100) NOT NULL,
    level VARCHAR(20) NOT NULL,
    message TEXT,
    is_failure BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_logs_staging_run
    ON raw_logs_staging (run_id);


CREATE TABLE IF NOT EXISTS metrics_staging (
    run_id VARCHAR(36) NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    service VARCHAR(100) NOT NULL,
    total_logs INTEGER NOT NULL,
    failure_count INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metrics_staging_run
    ON metrics_staging (run_id);
