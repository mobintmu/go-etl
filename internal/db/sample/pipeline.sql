-- Reuse the job and field mappings from the previous synthetic sample.
UPDATE pipeline_jobs
SET source_database = 'ClickHouseTestDB',
    source_database_type = 'clickhouse',
    source_table = 'sample_input',
    target_table = 'sample_output',
    updated_at = CURRENT_TIMESTAMP
WHERE pipeline_name = 'sample_pipeline'
  AND pipeline_version = 1
  AND env = 'test'
  AND source_database = 'ReadTestDB'
  AND source_database_type = 'postgres'
  AND source_table = 'raw_data'
  AND target_database = 'WriteTestDB'
  AND target_table = 'aggregate_data';

WITH sample_job AS (
    INSERT INTO pipeline_jobs (
        pipeline_name, env, source_database, source_database_type, source_table,
        target_database, target_database_type, target_table
    )
    SELECT
        'sample_pipeline', 'test', 'ClickHouseTestDB', 'clickhouse', 'sample_input',
        'WriteTestDB', 'postgres', 'sample_output'
    WHERE NOT EXISTS (
        SELECT 1 FROM pipeline_jobs
        WHERE pipeline_name = 'sample_pipeline' AND pipeline_version = 1 AND env = 'test'
    )
    RETURNING id
)
INSERT INTO pipeline_maps (
    job_id, source_fields, source_data_types, target_field, target_type, transformer, sort_order
)
SELECT id, mapping.*
FROM sample_job
CROSS JOIN (VALUES
    ('["label"]'::jsonb, '[{"field":"label","type":"TEXT"}]'::jsonb,
     'label', 'TEXT', 'identity', 1),
    ('["amount"]'::jsonb, '[{"field":"amount","type":"TEXT"}]'::jsonb,
     'amount', 'DOUBLE PRECISION', 'cast_to_double', 2)
) AS mapping;
