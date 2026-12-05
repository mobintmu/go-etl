package mapper

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go_etl/internal/pipelines/storage"

	"go_etl/internal/model"
)

// GetTypeTransformer returns the appropriate transformer for type conversions
// It looks up transformation rules based on source and target types
func GetTypeTransformer(sourceType, targetType string) (string, error) {
	sourceType = strings.TrimSpace(strings.ToLower(sourceType))
	targetType = strings.TrimSpace(strings.ToLower(targetType))

	// Identity mapping - same type
	if sourceType == targetType {
		return "identity", nil
	}

	// Search for matching rule
	for _, rule := range typeTransformationRules {
		if rule.SourceType == sourceType && rule.TargetType == targetType {
			return rule.TransformerName, nil
		}
	}

	// Default: generic cast transformer
	return "cast", errors.New("no specific transformer found for type conversion")
}

// NormalizeFieldName converts between naming conventions
func NormalizeFieldName(name string) string {
	// Remove spaces, convert to lowercase, snake_case
	normalized := strings.ReplaceAll(strings.ToLower(name), " ", "_")
	return normalized
}

// FindMatchingTargetField finds the target field that matches a source field
func FindMatchingTargetField(sourceField string, targetColumns map[string]string) (string, bool) {
	normalized := NormalizeFieldName(sourceField)

	// First try exact match (case-insensitive)
	for targetField := range targetColumns {
		if strings.ToLower(targetField) == normalized {
			return targetField, true
		}
	}

	// Try partial matching for common patterns
	for targetField := range targetColumns {
		targetNorm := NormalizeFieldName(targetField)
		if targetNorm == normalized {
			return targetField, true
		}
	}

	return "", false
}

// GenerateMapping creates pipeline mappings by comparing source and target column types
func (s *Service) GenerateMapping(ctx context.Context, jobID int, sourceData, targetData *model.TableData) ([]storage.PipelineMap, error) {
	if sourceData == nil || targetData == nil {
		return nil, fmt.Errorf("source or target data is nil")
	}

	var mappings []storage.PipelineMap
	sortOrder := 1

	// Track which target fields have been mapped
	mappedTargets := make(map[string]bool)

	// Iterate through source columns
	for sourceField, sourceType := range sourceData.ColumnTypes {
		targetField, found := FindMatchingTargetField(sourceField, targetData.ColumnTypes)
		if !found {
			fmt.Printf("Warning: No matching target field for source field: %s\n", sourceField)
			continue
		}

		targetType := targetData.ColumnTypes[targetField]
		transformer, err := GetTypeTransformer(sourceType, targetType)
		if err != nil {
			fmt.Printf("⚠️ Warning ⚠️: Failed to get transformer for %s -> %s: %v\n", sourceType, targetType, err)
			continue
		}

		mapping := storage.PipelineMap{
			JobID:        jobID,
			SourceFields: []string{sourceField},
			SourceDataTypes: []map[string]string{
				{
					"field": sourceField,
					"type":  sourceType,
				},
			},
			TargetField: targetField,
			TargetType:  targetType,
			Transformer: transformer,
			SortOrder:   sortOrder,
			IsActive:    true,
			CreatedAt:   time.Now(),
			UpdatedAt:   time.Now(),
		}

		mappings = append(mappings, mapping)
		mappedTargets[targetField] = true
		sortOrder++

		fmt.Printf("Mapped: %s (%s) -> %s (%s) [%s]\n",
			sourceField, sourceType, targetField, targetType, transformer)
	}

	// Check for unmapped target fields (columns that only exist in target)
	for targetField := range targetData.ColumnTypes {
		if !mappedTargets[targetField] {
			fmt.Printf("Info: Target field has no source mapping: %s\n", targetField)
		}
	}

	if len(mappings) == 0 {
		return nil, fmt.Errorf("no valid mappings found between source and target")
	}

	fmt.Printf("Generated %d mappings\n", len(mappings))
	return mappings, nil
}

// GenerateMappingSQL generates SQL INSERT statements for the mappings
func (s *Service) GenerateMappingSQL(jobID int, mappings []storage.PipelineMap) string {
	if len(mappings) == 0 {
		return ""
	}

	var sql strings.Builder
	sql.WriteString("INSERT INTO pipeline_maps (\n")
	sql.WriteString("    job_id,\n")
	sql.WriteString("    source_fields,\n")
	sql.WriteString("    source_data_types,\n")
	sql.WriteString("    target_field,\n")
	sql.WriteString("    target_type,\n")
	sql.WriteString("    transformer,\n")
	sql.WriteString("    sort_order,\n")
	sql.WriteString("    is_active\n")
	sql.WriteString(") VALUES\n")

	endLine := "    '%s',\n"

	for i, m := range mappings {
		sql.WriteString("(\n")
		sql.WriteString(fmt.Sprintf("    %d,\n", m.JobID))

		// Encode source_fields as JSONB
		sourceFieldsJSON := fmt.Sprintf(`'["%s"]'::jsonb`, strings.Join(m.SourceFields, `","`))
		sql.WriteString(fmt.Sprintf("    %s,\n", sourceFieldsJSON))

		// Encode source_data_types as JSONB
		typeJSON := fmt.Sprintf(`'[{"field": "%s", "type": "%s"}]'::jsonb`,
			m.SourceDataTypes[0]["field"], m.SourceDataTypes[0]["type"])
		sql.WriteString(fmt.Sprintf("    %s,\n", typeJSON))

		sql.WriteString(fmt.Sprintf(endLine, m.TargetField))
		sql.WriteString(fmt.Sprintf(endLine, m.TargetType))
		sql.WriteString(fmt.Sprintf(endLine, m.Transformer))
		sql.WriteString(fmt.Sprintf("    %d,\n", m.SortOrder))
		sql.WriteString("    TRUE\n")

		sql.WriteString(")")
		if i < len(mappings)-1 {
			sql.WriteString(",\n")
		} else {
			sql.WriteString(";\n")
		}
	}

	return sql.String()
}
