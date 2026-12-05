package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

// Column names for pipeline_actions table
const (
	ActionColumnID               = "id"
	ActionColumnJobID            = "job_id"
	ActionColumnAction           = "action"
	ActionColumnTotalRecords     = "total_records"
	ActionColumnProcessedRecords = "processed_records"
	ActionColumnFailedRecords    = "failed_records"
	ActionColumnMessage          = "message"
	ActionColumnDetails          = "details"
	ActionColumnRetryCount       = "retry_count"
	ActionColumnCreatedAt        = "created_at"
)

// Query column list for SELECT statements
const ColumnsPipelineAction = `
	id, job_id, action,
	total_records, processed_records, failed_records,
	message, details, retry_count, created_at
`

// JSONMap represents a flexible JSON object
type JSONMap map[string]interface{}

// Scan implements sql.Scanner interface
func (j *JSONMap) Scan(value interface{}) error {
	if value == nil {
		*j = make(JSONMap)
		return nil
	}

	bytes, ok := value.([]byte)
	if !ok {
		return fmt.Errorf("type assertion to []byte failed")
	}

	return json.Unmarshal(bytes, &j)
}

// Value implements driver.Valuer interface
func (j JSONMap) Value() (driver.Value, error) {
	if j == nil {
		return "{}", nil
	}
	return json.Marshal(j)
}

const (
	ActionReadingTable        = "reading_table"
	ActionReadTableCompleted  = "read_table_completed"
	ActionWritingTable        = "writing_table"
	ActionWriteTableCompleted = "write_table_completed"
	ActionFailed              = "failed"
	ActionWriteTableFailed    = "write_table_failed"
	ActionMappingCompleted    = "mapping_completed"
	ActionDone                = "done"
)

// PipelineAction represents a pipeline execution action
type PipelineAction struct {
	ID               int64     `db:"id" json:"id"`
	JobID            int       `db:"job_id" json:"job_id"`
	Action           string    `db:"action" json:"action"`
	TotalRecords     int       `db:"total_records" json:"total_records"`
	ProcessedRecords int       `db:"processed_records" json:"processed_records"`
	FailedRecords    int       `db:"failed_records" json:"failed_records"`
	Message          string    `db:"message" json:"message"`
	Details          JSONMap   `db:"details" json:"details"`
	RetryCount       int       `db:"retry_count" json:"retry_count"`
	CreatedAt        time.Time `db:"created_at" json:"created_at"`
}

// PipelineActionRepository handles database operations for pipeline actions
type PipelineActionRepository struct {
	db     *sql.DB
	logger *zap.Logger
}

type PipelineActionRepositoryParams struct {
	fx.In

	DB     *sql.DB `name:"WriteAggregateDB"`
	Logger *zap.Logger
}

// NewPipelineActionRepository creates a new repository instance
func NewPipelineActionRepository(params PipelineActionRepositoryParams) *PipelineActionRepository {
	return &PipelineActionRepository{
		db:     params.DB,
		logger: params.Logger,
	}
}

// scanRow maps a row into a PipelineAction struct
func (r *PipelineActionRepository) scanRow(scanner interface{ Scan(...interface{}) error }) (*PipelineAction, error) {
	var action PipelineAction
	err := scanner.Scan(
		&action.ID, &action.JobID, &action.Action,
		&action.TotalRecords, &action.ProcessedRecords, &action.FailedRecords,
		&action.Message, &action.Details, &action.RetryCount, &action.CreatedAt,
	)
	if err != nil {
		r.logger.Error("❌ Failed to scan pipeline action row", zap.Error(err))
		return nil, err
	}
	return &action, nil
}

// scanRows maps multiple rows into PipelineAction structs
func (r *PipelineActionRepository) scanRows(rows *sql.Rows) ([]PipelineAction, error) {
	var actions []PipelineAction
	for rows.Next() {
		action, err := r.scanRow(rows)
		if err != nil {
			r.logger.Error("❌ Failed to scan pipeline action", zap.Error(err))
			return nil, fmt.Errorf("failed to scan pipeline action: %w", err)
		}
		actions = append(actions, *action)
	}
	if err := rows.Err(); err != nil {
		r.logger.Error("❌ Error iterating rows", zap.Error(err))
		return nil, err
	}
	return actions, nil
}

// GetByID retrieves a specific pipeline action by ID
func (r *PipelineActionRepository) GetByID(ctx context.Context, id int64) (*PipelineAction, error) {
	if id <= 0 {
		r.logger.Warn("⚠️ Invalid pipeline action ID", zap.Int64("id", id))
		return nil, fmt.Errorf(MessageErrorPipelineActionIDNotValid)
	}

	query := fmt.Sprintf(`SELECT %s FROM pipeline_actions WHERE id = $1`, ColumnsPipelineAction)

	action, err := r.scanRow(r.db.QueryRowContext(ctx, query, id))
	if err == sql.ErrNoRows {
		r.logger.Debug("ℹ️ Pipeline action not found", zap.Int64("id", id))
		return nil, nil
	}
	if err != nil {
		r.logger.Error("❌ Failed to query pipeline action", zap.Int64("id", id), zap.Error(err))
		return nil, fmt.Errorf("failed to query pipeline action: %w", err)
	}

	return action, nil
}

// GetByJobID retrieves all pipeline actions for a specific job
func (r *PipelineActionRepository) GetByJobID(ctx context.Context, jobID int) ([]PipelineAction, error) {
	if jobID <= 0 {
		r.logger.Warn(MessageErrorInvalidJobID, zap.Int("job_id", jobID))
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}

	query := fmt.Sprintf(
		`SELECT %s FROM pipeline_actions WHERE job_id = $1 ORDER BY created_at DESC`,
		ColumnsPipelineAction,
	)

	rows, err := r.db.QueryContext(ctx, query, jobID)
	if err != nil {
		r.logger.Error("❌ Failed to query pipeline actions", zap.Int("job_id", jobID), zap.Error(err))
		return nil, fmt.Errorf("failed to query pipeline actions: %w", err)
	}
	defer rows.Close()

	actions, err := r.scanRows(rows)
	if err != nil {
		r.logger.Error("❌ Error iterating pipeline actions", zap.Int("job_id", jobID), zap.Error(err))
		return nil, fmt.Errorf("error iterating pipeline actions: %w", err)
	}

	return actions, nil
}

// GetLatestByJobID retrieves the most recent action for a specific job
func (r *PipelineActionRepository) GetLatestByJobID(ctx context.Context, jobID int) (*PipelineAction, error) {
	if jobID <= 0 {
		r.logger.Warn(MessageErrorInvalidJobID, zap.Int("job_id", jobID))
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}

	query := fmt.Sprintf(
		`SELECT %s FROM pipeline_actions WHERE job_id = $1 ORDER BY created_at DESC LIMIT 1`,
		ColumnsPipelineAction,
	)
	action, err := r.scanRow(r.db.QueryRowContext(ctx, query, jobID))
	if err == sql.ErrNoRows {
		r.logger.Debug("ℹ️ No pipeline actions found", zap.Int("job_id", jobID))
		return nil, nil
	}
	if err != nil {
		r.logger.Error("❌ Failed to query latest pipeline action", zap.Int("job_id", jobID), zap.Error(err))
		return nil, fmt.Errorf("failed to query latest pipeline action: %w", err)
	}

	return action, nil
}

// validateAction checks required fields for create operations
func (a *PipelineAction) validateAction() error {
	if a.JobID <= 0 {
		return fmt.Errorf("job_id must be greater than 0")
	}
	if a.Action == "" {
		return fmt.Errorf("action cannot be empty")
	}
	if a.TotalRecords < 0 {
		return fmt.Errorf("total_records cannot be negative")
	}
	if a.ProcessedRecords < 0 {
		return fmt.Errorf("processed_records cannot be negative")
	}
	if a.FailedRecords < 0 {
		return fmt.Errorf("failed_records cannot be negative")
	}
	if a.RetryCount < 0 {
		return fmt.Errorf("retry_count cannot be negative")
	}
	if a.ProcessedRecords > a.TotalRecords {
		return fmt.Errorf("processed_records cannot exceed total_records")
	}
	if a.FailedRecords > a.TotalRecords {
		return fmt.Errorf("failed_records cannot exceed total_records")
	}
	if a.ProcessedRecords+a.FailedRecords > a.TotalRecords {
		return fmt.Errorf("processed_records and failed_records combined cannot exceed total_records")
	}
	return nil
}

// Create inserts a new pipeline action
func (r *PipelineActionRepository) Create(ctx context.Context, action PipelineAction) (*PipelineAction, error) {
	if err := action.validateAction(); err != nil {
		r.logger.Warn("⚠️ Validation failed for new pipeline action", zap.Error(err))
		return nil, err
	}

	query := `
		INSERT INTO pipeline_actions (
			job_id, action,
			total_records, processed_records, failed_records,
			message, details, retry_count
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, created_at
	`

	result := action
	detailsJSON, err := action.Details.Value()
	if err != nil {
		r.logger.Error("❌ Failed to marshal details", zap.Int("job_id", action.JobID), zap.Error(err))
		return nil, fmt.Errorf("failed to marshal details: %w", err)
	}

	err = r.db.QueryRowContext(ctx, query,
		action.JobID, action.Action,
		action.TotalRecords, action.ProcessedRecords, action.FailedRecords,
		action.Message, detailsJSON, action.RetryCount,
	).Scan(&result.ID, &result.CreatedAt)

	if err != nil {
		r.logger.Error("❌ Failed to create pipeline action",
			zap.Int("job_id", action.JobID),
			zap.String("action", action.Action),
			zap.Error(err),
		)
		return nil, fmt.Errorf("failed to create pipeline action: %w", err)
	}

	return &result, nil
}

// Update updates an existing pipeline action
func (r *PipelineActionRepository) Update(ctx context.Context, action PipelineAction) (*PipelineAction, error) {
	if action.ID <= 0 {
		r.logger.Warn("⚠️ Invalid pipeline action ID for update", zap.Int64("id", action.ID))
		return nil, fmt.Errorf(MessageErrorPipelineActionIDNotValid)
	}

	if err := action.validateAction(); err != nil {
		r.logger.Warn("⚠️ Validation failed for pipeline action update",
			zap.Int64("id", action.ID),
			zap.Error(err),
		)
		return nil, err
	}

	query := `
		UPDATE pipeline_actions
		SET action = $1,
		    total_records = $2, processed_records = $3, failed_records = $4,
		    message = $5, details = $6, retry_count = $7
		WHERE id = $8
		RETURNING created_at
	`

	r.logger.Info("📝 Updating pipeline action",
		zap.Int64("id", action.ID),
		zap.String("action", action.Action),
	)

	detailsJSON, err := action.Details.Value()
	if err != nil {
		r.logger.Error("❌ Failed to marshal details", zap.Int64("id", action.ID), zap.Error(err))
		return nil, fmt.Errorf("failed to marshal details: %w", err)
	}

	result := action
	err = r.db.QueryRowContext(ctx, query,
		action.Action,
		action.TotalRecords, action.ProcessedRecords, action.FailedRecords,
		action.Message, detailsJSON, action.RetryCount,
		action.ID,
	).Scan(&result.CreatedAt)

	if err == sql.ErrNoRows {
		r.logger.Error("❌ Pipeline action not found", zap.Int64("id", action.ID))
		return nil, fmt.Errorf("pipeline action not found")
	}
	if err != nil {
		r.logger.Error("❌ Failed to update pipeline action", zap.Int64("id", action.ID), zap.Error(err))
		return nil, fmt.Errorf("failed to update pipeline action: %w", err)
	}

	r.logger.Info("✅ Updated pipeline action", zap.Int64("id", action.ID))
	return &result, nil
}

// Delete removes a pipeline action
func (r *PipelineActionRepository) Delete(ctx context.Context, id int64) error {
	if id <= 0 {
		r.logger.Warn("⚠️ Invalid pipeline action ID for deletion", zap.Int64("id", id))
		return fmt.Errorf(MessageErrorPipelineActionIDNotValid)
	}

	r.logger.Info("🗑️ Deleting pipeline action", zap.Int64("id", id))

	result, err := r.db.ExecContext(ctx, `DELETE FROM pipeline_actions WHERE id = $1`, id)
	if err != nil {
		r.logger.Error("❌ Failed to delete pipeline action", zap.Int64("id", id), zap.Error(err))
		return fmt.Errorf("failed to delete pipeline action: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		r.logger.Error("❌ Failed to get rows affected", zap.Int64("id", id), zap.Error(err))
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rows == 0 {
		r.logger.Error("❌ Pipeline action not found", zap.Int64("id", id))
		return fmt.Errorf("pipeline action not found")
	}

	r.logger.Info("✅ Deleted pipeline action", zap.Int64("id", id))
	return nil
}

// GetByJobIDAndAction retrieves pipeline actions filtered by job ID and action status
func (r *PipelineActionRepository) GetByJobIDAndAction(ctx context.Context, jobID int, actionStatus string) ([]PipelineAction, error) {
	if jobID <= 0 {
		r.logger.Warn(MessageErrorInvalidJobID, zap.Int("job_id", jobID))
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}
	if actionStatus == "" {
		r.logger.Warn("⚠️ Action status cannot be empty")
		return nil, fmt.Errorf("action status cannot be empty")
	}

	query := fmt.Sprintf(
		`SELECT %s FROM pipeline_actions WHERE job_id = $1 AND action = $2 ORDER BY created_at DESC`,
		ColumnsPipelineAction,
	)
	r.logger.Debug("🔍 Querying pipeline actions by job ID and action",
		zap.Int("job_id", jobID),
		zap.String("action", actionStatus),
	)

	rows, err := r.db.QueryContext(ctx, query, jobID, actionStatus)
	if err != nil {
		r.logger.Error("❌ Failed to query pipeline actions",
			zap.Int("job_id", jobID),
			zap.String("action", actionStatus),
			zap.Error(err),
		)
		return nil, fmt.Errorf("failed to query pipeline actions: %w", err)
	}
	defer rows.Close()

	actions, err := r.scanRows(rows)
	if err != nil {
		r.logger.Error("❌ Error iterating pipeline actions",
			zap.Int("job_id", jobID),
			zap.String("action", actionStatus),
			zap.Error(err),
		)
		return nil, fmt.Errorf("error iterating pipeline actions: %w", err)
	}

	return actions, nil
}
