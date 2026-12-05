package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/fx"
)

// Column names for pipeline_maps table
const (
	ColumnID              = "id"
	ColumnJobID           = "job_id"
	ColumnSourceFields    = "source_fields"
	ColumnSourceDataTypes = "source_data_types"
	ColumnTargetField     = "target_field"
	ColumnTargetType      = "target_type"
	ColumnTransformer     = "transformer"
	ColumnSortOrder       = "sort_order"
	ColumnIsActive        = "is_active"
	ColumnCreatedAt       = "created_at"
	ColumnUpdatedAt       = "updated_at"
)

// Query Column list for SELECT statements
const ColumnsPipelineMap = `
	id, job_id, source_fields, source_data_types, 
	target_field, target_type, transformer, sort_order, is_active, 
	created_at, updated_at
`

// PipelineMap represents a field mapping in the pipeline
type PipelineMap struct {
	ID              int64               `db:"id" json:"id"`
	JobID           int                 `db:"job_id" json:"job_id"`
	SourceFields    []string            `db:"source_fields" json:"source_fields"`
	SourceDataTypes []map[string]string `db:"source_data_types" json:"source_data_types"`
	TargetField     string              `db:"target_field" json:"target_field"`
	TargetType      string              `db:"target_type" json:"target_type"`
	Transformer     string              `db:"transformer" json:"transformer"`
	SortOrder       int                 `db:"sort_order" json:"sort_order"`
	IsActive        bool                `db:"is_active" json:"is_active"`
	CreatedAt       time.Time           `db:"created_at" json:"created_at"`
	UpdatedAt       time.Time           `db:"updated_at" json:"updated_at"`
}

// PipelineMapRepository handles database operations for pipeline maps
type PipelineMapRepository struct {
	db *sql.DB
}

type PipelineMapRepositoryParams struct {
	fx.In

	DB *sql.DB `name:"WriteAggregateDB"`
}

// NewPipelineMapRepository creates a new repository instance
func NewPipelineMapRepository(params PipelineMapRepositoryParams) *PipelineMapRepository {
	return &PipelineMapRepository{db: params.DB}
}

// GetByJobID retrieves all active pipeline maps for a job, ordered by sort_order
func (r *PipelineMapRepository) GetByJobID(ctx context.Context, jobID int) ([]PipelineMap, error) {
	query := `
		SELECT 
			id, job_id, source_fields, source_data_types, 
			target_field, target_type, transformer, sort_order, is_active, 
			created_at, updated_at
		FROM pipeline_maps
		WHERE job_id = $1 AND is_active = TRUE
		ORDER BY sort_order ASC
	`

	rows, err := r.db.QueryContext(ctx, query, jobID)
	if err != nil {
		return nil, fmt.Errorf("failed to query pipeline maps: %w", err)
	}
	defer rows.Close()

	var maps []PipelineMap
	for rows.Next() {
		var pm PipelineMap
		var sourceFieldsJSON []byte
		var sourceDataTypesJSON []byte

		err := rows.Scan(
			&pm.ID, &pm.JobID, &sourceFieldsJSON, &sourceDataTypesJSON,
			&pm.TargetField, &pm.TargetType, &pm.Transformer, &pm.SortOrder, &pm.IsActive,
			&pm.CreatedAt, &pm.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan pipeline map: %w", err)
		}

		// Unmarshal JSON fields
		if err := json.Unmarshal(sourceFieldsJSON, &pm.SourceFields); err != nil {
			return nil, fmt.Errorf("failed to unmarshal source_fields: %w", err)
		}
		if err := json.Unmarshal(sourceDataTypesJSON, &pm.SourceDataTypes); err != nil {
			return nil, fmt.Errorf("failed to unmarshal source_data_types: %w", err)
		}

		maps = append(maps, pm)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating pipeline maps: %w", err)
	}

	return maps, nil
}

// GetByID retrieves a specific pipeline map by ID
func (r *PipelineMapRepository) GetByID(ctx context.Context, id int64) (*PipelineMap, error) {
	query := `
		SELECT 
			id, job_id, source_fields, source_data_types,
			target_field, target_type, transformer, sort_order, is_active,
			created_at, updated_at
		FROM pipeline_maps
		WHERE id = $1
	`

	var pm PipelineMap
	var sourceFieldsJSON []byte
	var sourceDataTypesJSON []byte

	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&pm.ID, &pm.JobID, &sourceFieldsJSON, &sourceDataTypesJSON,
		&pm.TargetField, &pm.TargetType, &pm.Transformer, &pm.SortOrder, &pm.IsActive,
		&pm.CreatedAt, &pm.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query pipeline map: %w", err)
	}

	if err := json.Unmarshal(sourceFieldsJSON, &pm.SourceFields); err != nil {
		return nil, fmt.Errorf("failed to unmarshal source_fields: %w", err)
	}
	if err := json.Unmarshal(sourceDataTypesJSON, &pm.SourceDataTypes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal source_data_types: %w", err)
	}

	return &pm, nil
}

// Create inserts a new pipeline map
func (r *PipelineMapRepository) Create(ctx context.Context, pm PipelineMap) (*PipelineMap, error) {
	// Validate input
	if pm.JobID <= 0 {
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}
	if pm.TargetField == "" {
		return nil, fmt.Errorf("targetField cannot be empty")
	}
	if pm.TargetType == "" {
		return nil, fmt.Errorf("targetType cannot be empty")
	}
	if pm.Transformer == "" {
		return nil, fmt.Errorf("transformer cannot be empty")
	}
	if pm.SortOrder <= 0 {
		return nil, fmt.Errorf("sortOrder must be greater than 0")
	}

	sourceFieldsJSON, err := json.Marshal(pm.SourceFields)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal source_fields: %w", err)
	}

	sourceDataTypesJSON, err := json.Marshal(pm.SourceDataTypes)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal source_data_types: %w", err)
	}

	query := `
		INSERT INTO pipeline_maps (
			job_id, source_fields, source_data_types, target_field, target_type,
			transformer, sort_order, is_active
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, created_at, updated_at
	`

	result := pm
	err = r.db.QueryRowContext(ctx, query,
		pm.JobID, sourceFieldsJSON, sourceDataTypesJSON, pm.TargetField, pm.TargetType,
		pm.Transformer, pm.SortOrder, pm.IsActive,
	).Scan(&result.ID, &result.CreatedAt, &result.UpdatedAt)

	if err != nil {
		return nil, fmt.Errorf("failed to create pipeline map: %w", err)
	}

	return &result, nil
}

// Update updates an existing pipeline map
func (r *PipelineMapRepository) Update(ctx context.Context, pm *PipelineMap) error {
	sourceFieldsJSON, err := json.Marshal(pm.SourceFields)
	if err != nil {
		return fmt.Errorf("failed to marshal source_fields: %w", err)
	}

	sourceDataTypesJSON, err := json.Marshal(pm.SourceDataTypes)
	if err != nil {
		return fmt.Errorf("failed to marshal source_data_types: %w", err)
	}

	query := `
		UPDATE pipeline_maps
		SET source_fields = $1, source_data_types = $2, target_field = $3,
		    target_type = $4, transformer = $5, sort_order = $6, is_active = $7, updated_at = CURRENT_TIMESTAMP
		WHERE id = $8
		RETURNING updated_at
	`

	err = r.db.QueryRowContext(ctx, query,
		sourceFieldsJSON, sourceDataTypesJSON, pm.TargetField, pm.TargetType,
		pm.Transformer, pm.SortOrder, pm.IsActive, pm.ID,
	).Scan(&pm.UpdatedAt)

	if err == sql.ErrNoRows {
		return fmt.Errorf("pipeline map not found")
	}
	if err != nil {
		return fmt.Errorf("failed to update pipeline map: %w", err)
	}

	return nil
}

// Delete soft-deletes a pipeline map by setting is_active to false
func (r *PipelineMapRepository) Delete(ctx context.Context, id int64) error {
	query := `UPDATE pipeline_maps SET is_active = FALSE, updated_at = CURRENT_TIMESTAMP WHERE id = $1`
	result, err := r.db.ExecContext(ctx, query, id)
	if err != nil {
		return fmt.Errorf("failed to delete pipeline map: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rows == 0 {
		return fmt.Errorf("pipeline map not found")
	}

	return nil
}

// DeleteByJobID deletes all pipeline maps for a job
func (r *PipelineMapRepository) DeleteByJobID(ctx context.Context, jobID int) error {
	query := `UPDATE pipeline_maps SET is_active = FALSE, updated_at = CURRENT_TIMESTAMP WHERE job_id = $1`
	_, err := r.db.ExecContext(ctx, query, jobID)
	if err != nil {
		return fmt.Errorf("failed to delete pipeline maps by job_id: %w", err)
	}
	return nil
}

// GetSourceFieldsByJobID retrieves all unique source fields for a job
func (r *PipelineMapRepository) GetSourceFieldsByJobID(ctx context.Context, jobID int) ([]string, error) {
	if jobID <= 0 {
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}

	query := `
		SELECT DISTINCT jsonb_array_elements(source_fields)::text
		FROM pipeline_maps
		WHERE job_id = $1 AND is_active = TRUE
		ORDER BY 1
	`

	rows, err := r.db.QueryContext(ctx, query, jobID)
	if err != nil {
		return nil, fmt.Errorf("failed to query source fields: %w", err)
	}
	defer rows.Close()

	var fields []string
	for rows.Next() {
		var field string
		if err := rows.Scan(&field); err != nil {
			return nil, fmt.Errorf("failed to scan source field: %w", err)
		}
		fields = append(fields, field)
	}

	return fields, rows.Err()
}

// GetTargetFieldsByJobID retrieves all target fields for a job
func (r *PipelineMapRepository) GetTargetFieldsByJobID(ctx context.Context, jobID int) ([]string, error) {
	if jobID <= 0 {
		return nil, fmt.Errorf(MessageErrorInvalidJobID)
	}

	query := `
		SELECT target_field
		FROM pipeline_maps
		WHERE job_id = $1 AND is_active = TRUE
		ORDER BY sort_order
	`

	rows, err := r.db.QueryContext(ctx, query, jobID)
	if err != nil {
		return nil, fmt.Errorf("failed to query target fields: %w", err)
	}
	defer rows.Close()

	var fields []string
	for rows.Next() {
		var field string
		if err := rows.Scan(&field); err != nil {
			return nil, fmt.Errorf("failed to scan target field: %w", err)
		}
		fields = append(fields, field)
	}

	return fields, rows.Err()
}

// CountByJobID returns the count of active pipeline maps for a job
func (r *PipelineMapRepository) CountByJobID(ctx context.Context, jobID int) (int, error) {
	if jobID <= 0 {
		return 0, fmt.Errorf("invalid jobID: must be greater than 0")
	}

	query := `SELECT COUNT(*) FROM pipeline_maps WHERE job_id = $1 AND is_active = TRUE`

	var count int
	err := r.db.QueryRowContext(ctx, query, jobID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count pipeline maps: %w", err)
	}

	return count, nil
}
