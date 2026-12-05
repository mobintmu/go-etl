package mapper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"go_etl/internal/pipelines/storage"

	"go_etl/internal/utils"

	"go_etl/internal/model"

	"github.com/cespare/xxhash/v2"
	"go.uber.org/zap"
)

func (s *Service) GetMapping(ctx context.Context, jobID int) ([]storage.PipelineMap, error) {
	return s.repoMap.GetByJobID(ctx, jobID)
}

func (s *Service) DeleteMapping(ctx context.Context, jobID int) error {
	return s.repoMap.DeleteByJobID(ctx, jobID)
}

func (s *Service) CreateMapping(ctx context.Context, mapping storage.PipelineMap) (*storage.PipelineMap, error) {
	return s.repoMap.Create(ctx, mapping)
}

func (s *Service) UpdateMapping(ctx context.Context, mapping storage.PipelineMap) (*storage.PipelineMap, error) {
	return &mapping, s.repoMap.Update(ctx, &mapping)
}

func (s *Service) GetMappingByID(ctx context.Context, id int64) (*storage.PipelineMap, error) {
	return s.repoMap.GetByID(ctx, id)
}

// MapTableData transforms input TableData using pipeline mappings defined in a job
func (s *Service) MapTableData(ctx context.Context, jobID int, inputData *model.TableData) (*model.TableData, error) {
	if err := s.validateTableData(inputData); err != nil {
		s.logger.Error("failed to validate input data", zap.Error(err))
		s.repoAction.Create(ctx, storage.PipelineAction{
			JobID:   jobID,
			Action:  storage.ActionFailed,
			Message: fmt.Sprintf("failed to validate input data: %v", err),
		})
		return nil, err
	}

	pipelineJob, pipelineMaps, err := s.fetchJobAndMaps(ctx, jobID)
	if err != nil {
		s.logger.Error("failed to fetch job and maps", zap.Int("jobID", jobID), zap.Error(err))
		s.repoAction.Create(ctx, storage.PipelineAction{
			JobID:   jobID,
			Action:  storage.ActionFailed,
			Message: fmt.Sprintf("failed to fetch job and maps: %v", err),
		})
		return nil, err
	}

	if len(pipelineMaps) == 0 {
		s.logger.Warn(MessageErrorNoPipelineMaps, zap.Int("jobID", jobID))
		s.repoAction.Create(ctx, storage.PipelineAction{
			JobID:   jobID,
			Action:  storage.ActionFailed,
			Message: MessageErrorNoPipelineMaps,
		})
		return s.createEmptyTableData(inputData.TableName), errors.New(MessageErrorNoPipelineMaps)
	}

	outputData := &model.TableData{
		TableName:   pipelineJob.TargetTable,
		Rows:        make([]model.Row, 0, len(inputData.Rows)), // capacity hint, no elements
		Count:       len(inputData.Rows),
		ColumnTypes: make(map[string]string, len(pipelineMaps)),
	}

	s.buildColumnTypeMapping(outputData, pipelineMaps)

	if err := s.applyTransformations(jobID, inputData, outputData, pipelineMaps); err != nil {
		s.logger.Error("failed to apply transformations", zap.Int("jobID", jobID), zap.Error(err))
		s.repoAction.Create(ctx, storage.PipelineAction{
			JobID:   jobID,
			Action:  storage.ActionFailed,
			Message: fmt.Sprintf("failed to apply transformations: %v", err),
		})
		return nil, err
	}

	// ✅ inputData.Rows is already nil'd inside applyTransformations
	// The caller (Sync) should nil sourceData after this returns

	// Generate row hashes and make checksums
	s.buildRowHashes(outputData)
	// Add job_id to all rows
	s.buildJobID(outputData, jobID)

	s.logger.Info("table data mapped successfully",
		zap.Int("jobID", jobID),
		zap.Int("rowCount", outputData.Count))
	s.repoAction.Create(ctx, storage.PipelineAction{
		JobID:        jobID,
		Action:       storage.ActionMappingCompleted,
		Message:      "table data mapped successfully",
		TotalRecords: outputData.Count,
	})

	return outputData, nil
}

// buildRowHashes generates row_hash and row_checksum for each row
func (s *Service) buildRowHashes(outputData *model.TableData) {
	// Get columns excluding row_hash and row_checksum
	columns := make([]string, 0)
	for col := range outputData.ColumnTypes {
		if col != "row_hash" && col != "row_checksum" {
			columns = append(columns, col)
		}
	}
	//Sort by name Column
	sort.Strings(columns)
	outputData.RowChecksums = make([]model.RowChecksum, outputData.Count)

	for i, row := range outputData.Rows {
		h := xxhash.New()

		// Hash all field values
		for _, col := range columns {
			val, exists := row[col]
			if !exists {
				s.logger.Error("column not found in row",
					zap.Int("row_index", i),
					zap.String("column", col),
					zap.Int("row_count", outputData.Count))
				continue
			}

			dbType := outputData.ColumnTypes[col]
			convertedVal := utils.ConvertValue(val, dbType)

			if err := utils.HashFieldValue(h, convertedVal); err != nil {
				s.logger.Error("error hashing field",
					zap.Int("row_index", i),
					zap.String("column", col),
					zap.Error(err))
				continue
			}
		}

		hash := h.Sum64()
		checksum := fmt.Sprintf("%016x", hash)

		// Add hash to row
		row["row_hash"] = checksum
		// Add row_hash in column types if not exists
		if _, exists := outputData.ColumnTypes["row_hash"]; !exists {
			outputData.ColumnTypes["row_hash"] = "VARCHAR(32)"
		}

		// Store checksum metadata
		outputData.RowChecksums[i] = model.RowChecksum{
			Hash:       hash,
			Checksum:   checksum,
			FieldCount: len(columns),
			FieldNames: columns,
		}

	}
}

// validateTableData checks if input data is valid
func (s *Service) validateTableData(data *model.TableData) error {
	if data == nil {
		return fmt.Errorf("input table data cannot be nil")
	}
	if !data.HasRows() {
		s.logger.Warn("input table data has no rows")
		return fmt.Errorf("input table data has no rows")
	}
	return nil
}

// fetchJobAndMaps retrieves the pipeline job and its associated mappings
func (s *Service) fetchJobAndMaps(ctx context.Context, jobID int) (*storage.PipelineJob, []storage.PipelineMap, error) {
	job, err := s.RepoJob.GetByID(ctx, jobID)
	if err != nil {
		s.logger.Error("failed to get pipeline job", zap.Int("jobID", jobID), zap.Error(err))
		return nil, nil, fmt.Errorf("failed to get pipeline job %d: %w", jobID, err)
	}

	maps, err := s.repoMap.GetByJobID(ctx, jobID)
	if err != nil {
		s.logger.Error("failed to get pipeline maps", zap.Int("jobID", jobID), zap.Error(err))
		return nil, nil, fmt.Errorf("failed to get pipeline maps for job %d: %w", jobID, err)
	}

	return job, maps, nil
}

// createEmptyTableData creates an empty TableData with the given table name
func (s *Service) createEmptyTableData(tableName string) *model.TableData {
	return &model.TableData{
		TableName:   tableName,
		Rows:        []model.Row{},
		Count:       0,
		ColumnTypes: make(map[string]string),
	}
}

func (s *Service) buildColumnTypeMapping(outputData *model.TableData, pipelineMaps []storage.PipelineMap) {
	for _, pm := range pipelineMaps {
		outputData.ColumnTypes[pm.TargetField] = pm.TargetType
	}
}

// applyTransformations transforms all rows in the input data
func (s *Service) applyTransformations(jobID int, inputData *model.TableData, outputData *model.TableData, pipelineMaps []storage.PipelineMap) error {
	// Get all mapped source fields once
	activeMappedSourceFields := s.getActiveMappedSourceFields(pipelineMaps)

	for rowIdx, inputRow := range inputData.Rows {
		outputRow, err := s.transformSingleRow(jobID, rowIdx, inputRow, pipelineMaps)
		if err != nil {
			return err
		}

		// Add extra_data field with unmapped columns
		extraDataJSON, err := s.buildExtraData(inputRow, activeMappedSourceFields)
		if err == nil {
			outputRow["extra_data"] = extraDataJSON

			// Add extra_data column type if not exists
			if _, exists := outputData.ColumnTypes["extra_data"]; !exists {
				outputData.ColumnTypes["extra_data"] = "JSON"
			}
		}

		// ✅ append instead of index assign
		outputData.Rows = append(outputData.Rows, outputRow)
		// Release memory for this row immediately ---
		inputData.Rows[rowIdx] = nil
		// --------------------------------------------------------
	}

	// to ensure no underlying array references remain.
	inputData = nil

	return nil
}

// transformSingleRow applies all active pipeline mappings to a single row
func (s *Service) transformSingleRow(jobID int,
	rowIdx int,
	inputRow model.Row,
	pipelineMaps []storage.PipelineMap) (model.Row, error) {
	outputRow := make(model.Row, len(pipelineMaps))

	for _, pm := range pipelineMaps {
		if !pm.IsActive {
			continue
		}

		sourceValues := s.extractSourceValues(jobID, rowIdx, inputRow, pm.SourceFields)
		targetValue, err := s.applyFieldTransformation(jobID, rowIdx, pm, sourceValues)
		if err != nil {
			return nil, err
		}

		outputRow[pm.TargetField] = targetValue
	}

	return outputRow, nil
}

// applyFieldTransformation applies a transformer to field values with error handling and logging
func (s *Service) applyFieldTransformation(jobID int, rowIdx int, pm storage.PipelineMap, sourceValues []interface{}) (interface{}, error) {
	result, err := s.transform.Apply(pm.Transformer, sourceValues)
	if err != nil {
		s.logger.Error("transformation failed",
			zap.Int("jobID", jobID),
			zap.String("transformer", pm.Transformer),
			zap.String("targetField", pm.TargetField),
			zap.Int("rowIdx", rowIdx),
			zap.Error(err))
		return nil, fmt.Errorf("transformation failed for field %s: %w", pm.TargetField, err)
	}
	return result, nil
}

// extractSourceValues retrieves values for all source fields from a row
func (s *Service) extractSourceValues(jobID int, rowIdx int, inputRow model.Row, sourceFields []string) []interface{} {
	sourceValues := make([]interface{}, len(sourceFields))

	for i, sourceField := range sourceFields {
		val, exists := inputRow[sourceField]
		if !exists {
			s.logger.Warn("source field not found in input row",
				zap.Int("jobID", jobID),
				zap.String("sourceField", sourceField),
				zap.Int("rowIdx", rowIdx))
		}
		sourceValues[i] = val
	}

	return sourceValues
}

// buildJobID adds job_id to all rows in the output data
func (s *Service) buildJobID(outputData *model.TableData, jobID int) {
	// Add job_id column type if not exists
	if _, exists := outputData.ColumnTypes["job_id"]; !exists {
		outputData.ColumnTypes["job_id"] = "NUMERIC"
	}

	// Add job_id to each row
	for _, row := range outputData.Rows {
		row["job_id"] = jobID
	}
}

// Add this helper method to identify mapped source fields
func (s *Service) getActiveMappedSourceFields(pipelineMaps []storage.PipelineMap) map[string]bool {
	mappedFields := make(map[string]bool)
	for _, pm := range pipelineMaps {
		if pm.IsActive {
			for _, sourceField := range pm.SourceFields {
				mappedFields[sourceField] = true
			}
		}
	}
	return mappedFields
}

// Add this helper method to build extra_data JSON for unmapped columns
func (s *Service) buildExtraData(inputRow model.Row, activeMappedSourceFields map[string]bool) (string, error) {
	extraData := make(map[string]interface{})

	for col, val := range inputRow {
		if !activeMappedSourceFields[col] && !excludedColumnNames(col) {
			extraData[col] = val
		}
	}

	// If no unmapped columns, return empty JSON object
	if len(extraData) == 0 {
		return "{}", fmt.Errorf("no unmapped columns for extra_data")
	}

	// Convert to JSON string
	jsonBytes, err := json.Marshal(extraData)
	if err != nil {
		return "", fmt.Errorf("failed to marshal extra_data: %w", err)
	}

	return string(jsonBytes), nil
}

func excludedColumnNames(input string) bool {
	excludedColumns := map[string]bool{
		"id":           true,
		"row_hash":     true,
		"row_checksum": true,
		"created_at":   true,
		"updated_at":   true,
		"deleted_at":   true,
	}
	return excludedColumns[input]
}
