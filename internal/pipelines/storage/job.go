package storage

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go.uber.org/fx"
)

// Column names for pipeline_jobs table
const (
	JobColumnID                      = "id"
	JobColumnPipelineName            = "pipeline_name"
	JobColumnPipelineVersion         = "pipeline_version"
	JobColumnEnv                     = "env"
	JobColumnSourceDatabase          = "source_database"
	JobColumnSourceDatabaseType      = "source_database_type"
	JobColumnSourceTable             = "source_table"
	JobColumnTargetDatabase          = "target_database"
	JobColumnTargetDatabaseType      = "target_database_type"
	JobColumnTargetTable             = "target_table"
	JobColumnBatchWriteSize          = "batch_write_size"
	JobColumnParallelThreads         = "parallel_threads"
	JobColumnTimeoutSeconds          = "timeout_seconds"
	JobColumnRetryAttempts           = "retry_attempts"
	JobColumnRetryDelaySeconds       = "retry_delay_seconds"
	JobColumnCronStartMinMinutes     = "cron_start_min_minutes"
	JobColumnCronStartMaxMinutes     = "cron_start_max_minutes"
	JobColumnCronOptimizationMinutes = "cron_optimization_minutes"
	JobColumnStatus                  = "status"
	JobColumnEnable                  = "enable"
	JobColumnCreatedAt               = "created_at"
	JobColumnUpdatedAt               = "updated_at"
	JobColumnQuery                   = "query"
	JobColumnStartHourETL            = "start_hour_etl"
	JobColumnEndHourETL              = "end_hour_etl"
)

// Query column list for SELECT statements
const ColumnsPipelineJob = `
	id, pipeline_name, pipeline_version, env,
	source_database, source_database_type, source_table,
	target_database, target_database_type, target_table,
	batch_write_size, parallel_threads, timeout_seconds,
	retry_attempts, retry_delay_seconds,
	cron_start_min_minutes, cron_start_max_minutes, cron_optimization_minutes,
	status, enable, created_at, updated_at,
	query, start_hour_etl, end_hour_etl
`

// PipelineJob represents a pipeline job configuration
type PipelineJob struct {
	ID                      int       `db:"id" json:"id"`
	PipelineName            string    `db:"pipeline_name" json:"pipeline_name"`
	PipelineVersion         int       `db:"pipeline_version" json:"pipeline_version"`
	Env                     string    `db:"env" json:"env"`
	SourceDatabase          string    `db:"source_database" json:"source_database"`
	SourceDatabaseType      string    `db:"source_database_type" json:"source_database_type"`
	SourceTable             string    `db:"source_table" json:"source_table"`
	TargetDatabase          string    `db:"target_database" json:"target_database"`
	TargetDatabaseType      string    `db:"target_database_type" json:"target_database_type"`
	TargetTable             string    `db:"target_table" json:"target_table"`
	BatchWriteSize          int       `db:"batch_write_size" json:"batch_write_size"`
	ParallelThreads         int       `db:"parallel_threads" json:"parallel_threads"`
	TimeoutSeconds          int       `db:"timeout_seconds" json:"timeout_seconds"`
	RetryAttempts           int       `db:"retry_attempts" json:"retry_attempts"`
	RetryDelaySeconds       int       `db:"retry_delay_seconds" json:"retry_delay_seconds"`
	CronStartMinMinutes     int       `db:"cron_start_min_minutes" json:"cron_start_min_minutes"`
	CronStartMaxMinutes     int       `db:"cron_start_max_minutes" json:"cron_start_max_minutes"`
	CronOptimizationMinutes int       `db:"cron_optimization_minutes" json:"cron_optimization_minutes"`
	Status                  string    `db:"status" json:"status"`
	Enable                  bool      `db:"enable" json:"enable"`
	CreatedAt               time.Time `db:"created_at" json:"created_at"`
	UpdatedAt               time.Time `db:"updated_at" json:"updated_at"`
	Query                   *string   `db:"query" json:"query,omitempty"`
	StartHourETL            *int      `db:"start_hour_etl" json:"start_hour_etl,omitempty"`
	EndHourETL              *int      `db:"end_hour_etl" json:"end_hour_etl,omitempty"`
}

// PipelineJobRepository handles database operations for pipeline jobs
type PipelineJobRepository struct {
	db *sql.DB
}

type PipelineJobRepositoryParams struct {
	fx.In

	DB *sql.DB `name:"WriteAggregateDB"`
}

// NewPipelineJobRepository creates a new repository instance
func NewPipelineJobRepository(params PipelineJobRepositoryParams) *PipelineJobRepository {
	return &PipelineJobRepository{db: params.DB}
}

// scanRow maps a row into a PipelineJob struct
func (r *PipelineJobRepository) scanRow(scanner interface{ Scan(...interface{}) error }) (*PipelineJob, error) {
	var job PipelineJob
	err := scanner.Scan(
		&job.ID, &job.PipelineName, &job.PipelineVersion, &job.Env,
		&job.SourceDatabase, &job.SourceDatabaseType, &job.SourceTable,
		&job.TargetDatabase, &job.TargetDatabaseType, &job.TargetTable,
		&job.BatchWriteSize, &job.ParallelThreads, &job.TimeoutSeconds,
		&job.RetryAttempts, &job.RetryDelaySeconds,
		&job.CronStartMinMinutes, &job.CronStartMaxMinutes, &job.CronOptimizationMinutes,
		&job.Status, &job.Enable, &job.CreatedAt, &job.UpdatedAt,
		&job.Query, &job.StartHourETL, &job.EndHourETL,
	)
	if err != nil {
		return nil, err
	}
	return &job, nil
}

// scanRows maps multiple rows into PipelineJob structs
func (r *PipelineJobRepository) scanRows(rows *sql.Rows) ([]PipelineJob, error) {
	var jobs []PipelineJob
	for rows.Next() {
		job, err := r.scanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to scan pipeline job: %w", err)
		}
		jobs = append(jobs, *job)
	}
	return jobs, rows.Err()
}

// GetByID retrieves a specific pipeline job by ID
func (r *PipelineJobRepository) GetByID(ctx context.Context, id int) (*PipelineJob, error) {
	if id <= 0 {
		return nil, fmt.Errorf(MessageErrorInvalidID)
	}

	query := fmt.Sprintf(`SELECT %s FROM pipeline_jobs WHERE id = $1`, ColumnsPipelineJob)
	job, err := r.scanRow(r.db.QueryRowContext(ctx, query, id))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query pipeline job: %w", err)
	}

	return job, nil
}

// GetByName retrieves a pipeline job by name (latest version)
func (r *PipelineJobRepository) GetByName(ctx context.Context, name string) (*PipelineJob, error) {
	if name == "" {
		return nil, fmt.Errorf("pipeline name cannot be empty")
	}

	query := fmt.Sprintf(
		`SELECT %s FROM pipeline_jobs WHERE pipeline_name = $1 ORDER BY pipeline_version DESC LIMIT 1`,
		ColumnsPipelineJob,
	)
	job, err := r.scanRow(r.db.QueryRowContext(ctx, query, name))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query pipeline job by name: %w", err)
	}

	return job, nil
}

// GetAllEnabled retrieves all enabled pipeline jobs
func (r *PipelineJobRepository) GetAllEnabled(ctx context.Context) ([]PipelineJob, error) {
	query := fmt.Sprintf(`SELECT %s FROM pipeline_jobs WHERE enable = TRUE ORDER BY created_at ASC`, ColumnsPipelineJob)

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query enabled pipeline jobs: %w", err)
	}
	defer rows.Close()

	jobs, err := r.scanRows(rows)
	if err != nil {
		return nil, fmt.Errorf("error iterating pipeline jobs: %w", err)
	}

	return jobs, nil
}

// validateJob checks required fields for create/update operations
func (job *PipelineJob) validateJob() error {
	if job.PipelineName == "" {
		return fmt.Errorf("pipelineName cannot be empty")
	}
	if job.Env == "" {
		return fmt.Errorf("env cannot be empty")
	}
	if job.SourceDatabase == "" {
		return fmt.Errorf("sourceDatabase cannot be empty")
	}
	if job.SourceTable == "" {
		return fmt.Errorf("sourceTable cannot be empty")
	}
	if job.TargetDatabase == "" {
		return fmt.Errorf("targetDatabase cannot be empty")
	}
	if job.TargetTable == "" {
		return fmt.Errorf("targetTable cannot be empty")
	}
	if job.BatchWriteSize <= 0 {
		return fmt.Errorf("batchWriteSize must be greater than 0")
	}
	if job.ParallelThreads <= 0 {
		return fmt.Errorf("parallelThreads must be greater than 0")
	}
	if job.Status == "" {
		return fmt.Errorf("status cannot be empty")
	}
	return nil
}

// jobArgs returns the arguments for insert/update queries in consistent order
func (job *PipelineJob) jobArgs() []interface{} {
	return []interface{}{
		job.PipelineName, job.PipelineVersion, job.Env,
		job.SourceDatabase, job.SourceDatabaseType, job.SourceTable,
		job.TargetDatabase, job.TargetDatabaseType, job.TargetTable,
		job.BatchWriteSize, job.ParallelThreads, job.TimeoutSeconds,
		job.RetryAttempts, job.RetryDelaySeconds,
		job.CronStartMinMinutes, job.CronStartMaxMinutes, job.CronOptimizationMinutes,
		job.Status, job.Enable,
		job.Query, job.StartHourETL, job.EndHourETL,
	}
}

// Create inserts a new pipeline job
func (r *PipelineJobRepository) Create(ctx context.Context, job PipelineJob) (*PipelineJob, error) {
	if err := job.validateJob(); err != nil {
		return nil, err
	}

	query := `
		INSERT INTO pipeline_jobs (
			pipeline_name, pipeline_version, env,
			source_database, source_database_type, source_table,
			target_database, target_database_type, target_table,
			batch_write_size, parallel_threads, timeout_seconds,
			retry_attempts, retry_delay_seconds,
			cron_start_min_minutes, cron_start_max_minutes, cron_optimization_minutes,
			status, enable,
			query, start_hour_etl, end_hour_etl
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
		RETURNING id, created_at, updated_at
	`

	result := job
	err := r.db.QueryRowContext(ctx, query, job.jobArgs()...).
		Scan(&result.ID, &result.CreatedAt, &result.UpdatedAt)

	if err != nil {
		return nil, fmt.Errorf("failed to create pipeline job: %w", err)
	}

	return &result, nil
}

// Update updates an existing pipeline job
func (r *PipelineJobRepository) Update(ctx context.Context, job PipelineJob) (*PipelineJob, error) {
	if job.ID <= 0 {
		return nil, fmt.Errorf(MessageErrorInvalidID)
	}

	if err := job.validateJob(); err != nil {
		return nil, err
	}

	// Updated Query: Added query, start_hour_etl, end_hour_etl to the SET clause
	query := `
        UPDATE pipeline_jobs
        SET pipeline_name = $1, pipeline_version = $2, env = $3,
            source_database = $4, source_database_type = $5, source_table = $6,
            target_database = $7, target_database_type = $8, target_table = $9,
            batch_write_size = $10, parallel_threads = $11, timeout_seconds = $12,
            retry_attempts = $13, retry_delay_seconds = $14,
            cron_start_min_minutes = $15, cron_start_max_minutes = $16, cron_optimization_minutes = $17,
            status = $18, enable = $19, query = $20, start_hour_etl = $21, end_hour_etl = $22,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = $23
        RETURNING updated_at
    `

	args := append(job.jobArgs(), job.ID)
	result := job
	err := r.db.QueryRowContext(ctx, query, args...).Scan(&result.UpdatedAt)

	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("pipeline job not found")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to update pipeline job: %w", err)
	}

	return &result, nil
}

// Delete soft-deletes a pipeline job by setting enable to false
func (r *PipelineJobRepository) Delete(ctx context.Context, id int) error {
	if id <= 0 {
		return fmt.Errorf(MessageErrorInvalidID)
	}

	result, err := r.db.ExecContext(ctx, `UPDATE pipeline_jobs SET enable = FALSE, updated_at = CURRENT_TIMESTAMP WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("failed to delete pipeline job: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rows == 0 {
		return fmt.Errorf("pipeline job not found")
	}

	return nil
}

// CountEnabled returns the count of enabled pipeline jobs
func (r *PipelineJobRepository) CountEnabled(ctx context.Context) (int, error) {
	var count int
	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pipeline_jobs WHERE enable = TRUE`).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count enabled pipeline jobs: %w", err)
	}

	return count, nil
}
