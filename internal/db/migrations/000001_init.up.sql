BEGIN;

-- ============================================
-- TABLE 1: PIPELINE_JOBS (Main Configuration)
-- ============================================
CREATE TABLE IF NOT EXISTS pipeline_jobs (
    id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(255) NOT NULL,
    pipeline_version INT NOT NULL DEFAULT 1,
    env VARCHAR(50) NOT NULL DEFAULT 'test',
    
    -- Source Database Configuration
    source_database VARCHAR(255) NOT NULL,
    source_database_type VARCHAR(50) NOT NULL,
    source_table VARCHAR(255) NOT NULL,
    
    -- Target Database Configuration
    target_database VARCHAR(255) NOT NULL,
    target_database_type VARCHAR(50) NOT NULL,
    target_table VARCHAR(255) NOT NULL,
    
    -- Job Configuration
    batch_write_size INT DEFAULT 1000 NOT NULL,
    parallel_threads INT DEFAULT 4 NOT NULL,
    timeout_seconds INT DEFAULT 3600 NOT NULL,
    retry_attempts INT DEFAULT 3 NOT NULL,
    retry_delay_seconds INT DEFAULT 60 NOT NULL,
    
    -- Cron Scheduling
    cron_start_min_minutes INT DEFAULT 5 NOT NULL,
    cron_start_max_minutes INT DEFAULT 30 NOT NULL,
    cron_optimization_minutes INT DEFAULT 15 NOT NULL,
    
    -- Status & Audit
    enable BOOLEAN DEFAULT TRUE NOT NULL,
    status VARCHAR(50) DEFAULT '' NOT NULL, --  'running', 'completed'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,


    -- Constraints
    CONSTRAINT valid_cron_times CHECK (cron_start_min_minutes < cron_start_max_minutes),
    CONSTRAINT valid_batch_size CHECK (batch_write_size > 0),
    CONSTRAINT valid_threads CHECK (parallel_threads > 0),
    CONSTRAINT valid_timeout CHECK (timeout_seconds > 0),
    CONSTRAINT valid_retry_attempts CHECK (retry_attempts >= 0),
    CONSTRAINT valid_retry_delay CHECK (retry_delay_seconds > 0),
    CONSTRAINT valid_cron_optimization CHECK (cron_optimization_minutes > 0)
);

-- Indexes for pipeline_jobs
CREATE INDEX IF NOT EXISTS idx_pipeline_name ON pipeline_jobs(status);

ALTER TABLE pipeline_jobs 
ADD COLUMN query TEXT DEFAULT NULL,
ADD COLUMN start_hour_etl INT DEFAULT NULL,
ADD COLUMN end_hour_etl INT DEFAULT NULL;

-- Optional: Add a check constraint to ensure hours are valid
ALTER TABLE pipeline_jobs 
ADD CONSTRAINT valid_etl_hours CHECK (
    (start_hour_etl IS NULL OR (start_hour_etl >= 0 AND start_hour_etl <= 23)) AND
    (end_hour_etl IS NULL OR (end_hour_etl >= 0 AND end_hour_etl <= 23))
);

-- ============================================
-- TABLE 4: PIPELINE_ACTIONS (Execution History)
-- ============================================
CREATE TABLE pipeline_actions (
    id BIGSERIAL PRIMARY KEY,
    job_id INT NOT NULL REFERENCES pipeline_jobs(id) ON DELETE CASCADE,
    
    -- Execution Tracking
    action VARCHAR(50) NOT NULL, -- 'pending', 'running', 'completed', 'failed', 'cancelled'
    
    -- Processing Details
    total_records INT DEFAULT 0 NOT NULL,
    processed_records INT DEFAULT 0 NOT NULL,
    failed_records INT DEFAULT 0 NOT NULL,
    
    message TEXT DEFAULT '' NOT NULL,
    details JSON DEFAULT '{}' NOT NULL,
    retry_count INT DEFAULT 0 NOT NULL,
    
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    
    -- Constraints
    CONSTRAINT valid_total_records CHECK (total_records >= 0),
    CONSTRAINT valid_processed_records CHECK (processed_records >= 0),
    CONSTRAINT valid_failed_records CHECK (failed_records >= 0),
    CONSTRAINT valid_retry_count CHECK (retry_count >= 0),
    CONSTRAINT valid_processed_vs_total CHECK (processed_records <= total_records),
    CONSTRAINT valid_failed_vs_total CHECK (failed_records <= total_records)
);

-- Indexes for pipeline_actions
CREATE INDEX idx_pipeline_actions_job_id ON pipeline_actions(job_id);

-- Create pipeline_maps table
CREATE TABLE IF NOT EXISTS pipeline_maps (
    id BIGSERIAL PRIMARY KEY,
    job_id INT NOT NULL REFERENCES pipeline_jobs(id) ON DELETE CASCADE,
    
    -- Data Type Information
    source_fields JSONB NOT NULL DEFAULT '[]'::jsonb,
    source_data_types JSONB NOT NULL DEFAULT '[]'::jsonb,
    
    -- Field Mapping
    target_field VARCHAR(255) NOT NULL,
    target_type VARCHAR(100) NOT NULL,
    
    -- Transformation
    transformer VARCHAR(500) NOT NULL,
    
    -- Ordering and Status
    sort_order INT NOT NULL,
    is_active BOOLEAN DEFAULT TRUE NOT NULL,
    
    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    
    -- Check Constraints
    CONSTRAINT valid_sort_order CHECK (sort_order > 0)
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_pipeline_maps_job_id 
    ON pipeline_maps(job_id);

CREATE INDEX IF NOT EXISTS idx_pipeline_maps_sort_order 
    ON pipeline_maps(job_id, sort_order);

CREATE INDEX IF NOT EXISTS idx_pipeline_maps_active 
    ON pipeline_maps(job_id, is_active) WHERE is_active = TRUE;

COMMIT;
