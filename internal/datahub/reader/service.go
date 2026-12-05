package reader

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"

	"go_etl/internal/model"
	"go_etl/internal/pipelines/storage"
	"go_etl/internal/utils"

	"go.uber.org/zap"
)

func (r *Service) ReadTablePostgresql(ctx context.Context, databaseName string, tableName string, jobID int, rowLimit int, queryStr *string) (*model.TableData, error) {
	return r.readTableWithLimit(ctx, databaseName, tableName, jobID, rowLimit, queryStr, true)
}

func (r *Service) ReadTableClickHouse(ctx context.Context, databaseName string, tableName string, jobID int, rowLimit int, queryStr *string) (*model.TableData, error) {
	return r.readTableWithLimit(ctx, databaseName, tableName, jobID, rowLimit, queryStr, false)
}

func (r *Service) ReadTable(ctx context.Context, databaseType, databaseName, tableName string, jobID, rowLimit int, queryStr *string) (*model.TableData, error) {
	switch strings.ToLower(databaseType) {
	case "postgres", "postgresql":
		return r.ReadTablePostgresql(ctx, databaseName, tableName, jobID, rowLimit, queryStr)
	case "clickhouse":
		return r.ReadTableClickHouse(ctx, databaseName, tableName, jobID, rowLimit, queryStr)
	default:
		return nil, fmt.Errorf("unsupported source database type %q", databaseType)
	}
}

func (r *Service) readTableWithLimit(ctx context.Context, databaseName string, tableName string, jobID int, rowLimit int, queryStr *string, countRows bool) (*model.TableData, error) {
	query := ""
	if queryStr != nil {
		query = *queryStr
	}
	tableName = strings.ReplaceAll(tableName, `"`, `""`) // Escape double quotes
	countQuery := ""
	if countRows {
		countQuery = fmt.Sprintf("SELECT COUNT(*) FROM %s", tableName)
	}
	selectQuery := ""
	if query != "" && rowLimit > 0 {
		selectQuery = fmt.Sprintf("%s LIMIT %d", query, rowLimit)
	} else if query != "" && rowLimit == 0 {
		selectQuery = query
	} else if query == "" && rowLimit > 0 {
		selectQuery = fmt.Sprintf("SELECT * FROM %s LIMIT %d", tableName, rowLimit)
	} else {
		selectQuery = fmt.Sprintf("SELECT * FROM %s", tableName)
	}
	return r.readTableGeneric(ctx, databaseName, tableName, jobID, countQuery, selectQuery)
}

// readTableGeneric contains the shared logic
func (r *Service) readTableGeneric(
	ctx context.Context,
	databaseName, tableName string,
	jobID int,
	countQuery, selectQuery string,
) (*model.TableData, error) {
	db, err := r.DataLayer.GetDatabase(databaseName)
	if err != nil {
		return nil, fmt.Errorf("get database failed: %w", err)
	}

	// count total rows
	var total int64
	if countQuery != "" {
		if err := db.QueryRowContext(ctx, countQuery).Scan(&total); err != nil {
			return nil, fmt.Errorf("%s failed to get total count: %w", tableName, err)
		}
		r.logger.Info("total rows in table", zap.String("table_name", tableName), zap.Int64("total_rows", total))
	}

	rows, err := db.QueryContext(ctx, selectQuery)
	if err != nil {
		return nil, fmt.Errorf("query failed: %w", err)
	}
	defer rows.Close()

	columns, columnTypeMap, err := r.extractColumnMetadata(rows)
	if err != nil {
		return nil, err
	}

	r.repoAction.Create(ctx, storage.PipelineAction{
		JobID:   jobID,
		Action:  storage.ActionReadingTable,
		Message: fmt.Sprintf("Reading table %s from database %s", tableName, databaseName),
	})
	r.logger.Info("reading table", zap.String("table_name", tableName))

	tableRows, rowChecksums, err := r.scanAndProcessRows(ctx, rows, columns, columnTypeMap, tableName, total, jobID)
	if err != nil {
		return nil, err
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row iteration error: %w", err)
	}

	r.repoAction.Create(ctx, storage.PipelineAction{
		JobID:        jobID,
		Action:       storage.ActionReadTableCompleted,
		Message:      fmt.Sprintf("Completed reading table %s from database %s", tableName, databaseName),
		TotalRecords: len(tableRows),
	})
	r.logger.Info("completed reading table", zap.String("table_name", tableName), zap.Int("row_count", len(tableRows)))

	return &model.TableData{
		TableName:    tableName,
		Rows:         tableRows,
		Count:        len(tableRows),
		ColumnTypes:  columnTypeMap,
		RowChecksums: rowChecksums,
	}, nil
}

// extractColumnMetadata extracts column names and types from the query result
func (r *Service) extractColumnMetadata(rows *sql.Rows) ([]string, map[string]string, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, nil, fmt.Errorf("get columns failed: %w", err)
	}

	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, nil, fmt.Errorf("get column types failed: %w", err)
	}

	columnTypeMap := make(map[string]string, len(columnTypes))
	for _, ct := range columnTypes {
		columnTypeMap[ct.Name()] = ct.DatabaseTypeName()
	}

	return columns, columnTypeMap, nil
}

func (r *Service) scanAndProcessRows(
	ctx context.Context,
	rows *sql.Rows,
	columns []string,
	columnTypeMap map[string]string,
	tableName string,
	totalRows int64,
	jobID int,
) ([]model.Row, []model.RowChecksum, error) {
	tableRows := make([]model.Row, 0)
	rowChecksums := make([]model.RowChecksum, 0)
	rowIndex := 0
	startTime := time.Now()

	for rows.Next() {
		row, _, err := r.processRow(rows, columns, columnTypeMap, rowIndex)
		if err != nil {
			return nil, nil, err
		}

		tableRows = append(tableRows, row)
		rowIndex++

		// Log progress every 5000 rows
		if rowIndex%5000 == 0 {
			r.logProgress(rowIndex, totalRows, startTime, tableName)
		}
	}

	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("rows iteration error: %w", err)
	}

	return tableRows, rowChecksums, nil
}

func (r *Service) processRow(
	rows *sql.Rows,
	columns []string,
	columnTypeMap map[string]string,
	rowIndex int,
) (model.Row, model.RowChecksum, error) {
	values, err := r.scanRowValues(rows, columns, rowIndex)
	if err != nil {
		return nil, model.RowChecksum{}, err
	}

	row := r.convertValues(values, columns, columnTypeMap)

	// if need to calculate checksum, implement here

	return row, model.RowChecksum{}, nil
}

// scanRowValues scans raw values from database
func (r *Service) scanRowValues(rows *sql.Rows, columns []string, rowIndex int) ([]interface{}, error) {
	values := make([]interface{}, len(columns))
	valuePointers := make([]interface{}, len(columns))

	for i := range columns {
		valuePointers[i] = &values[i]
	}

	if err := rows.Scan(valuePointers...); err != nil {
		return nil, fmt.Errorf("failed to scan row %d: %w", rowIndex, err)
	}

	return values, nil
}

// convertValues converts raw values to proper types without hashing
func (r *Service) convertValues(
	values []interface{},
	columns []string,
	columnTypeMap map[string]string,
) model.Row {
	row := make(model.Row, len(columns))

	for i, col := range columns {
		val := values[i]
		dbType := columnTypeMap[col]

		// Convert value based on database type
		convertedVal := utils.ConvertValue(val, dbType)
		row[col] = convertedVal
	}

	return row
}

// logProgress logs speed, progress %, remaining time, and elapsed time using Zap.
func (r *Service) logProgress(
	rowIndex int,
	totalRows int64,
	startTime time.Time,
	tableName string,
) {
	elapsed := time.Since(startTime).Seconds()
	if elapsed <= 0 {
		return
	}

	speed := float64(rowIndex) / elapsed

	if totalRows > 0 {
		pct := math.Ceil(float64(rowIndex) / float64(totalRows) * 100)
		remaining := float64(totalRows-int64(rowIndex)) / speed

		r.logger.Info("Table processing progress",
			zap.String("table", tableName),
			zap.Float64("progress_pct", pct),
			zap.Float64("speed_rps", speed),
			zap.Float64("remaining_seconds", remaining),
			zap.Float64("elapsed_seconds", elapsed),
		)
		// r.repoAction.Create(ctx, storage.PipelineAction{
		// 	TotalRecords:     int(totalRows),
		// 	ProcessedRecords: rowIndex,
		// 	JobID:            jobID,
		// 	Action:           storage.ActionReadingTable,
		// 	Message:          fmt.Sprintf("Processing table %s: %.0f%% complete", tableName, pct),
		// })
	}
}
