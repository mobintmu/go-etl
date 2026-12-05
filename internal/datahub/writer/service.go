package writer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"go_etl/internal/pipelines/storage"

	"go_etl/internal/model"

	"go.uber.org/zap"
)

var (
	errNoRowsToWrite     = "no rows to write"
	autoIncrementColumns = map[string]bool{"id": true}
)

func (w *Service) WriteTable(ctx context.Context, databaseName string, tableData *model.TableData, job *storage.PipelineJob) (*model.BatchResult, error) {
	if !tableData.HasRows() {
		w.logger.Warn(errNoRowsToWrite, zap.String("table", tableData.TableName))
		return nil, errors.New(errNoRowsToWrite)
	}

	db, err := w.dataLayer.GetDatabase(databaseName)
	if err != nil {
		return nil, fmt.Errorf("get database failed: %w", err)
	}

	// Start transaction for the entire operation
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin transaction failed: %w", err)
	}
	defer tx.Rollback()

	// Step 1: Soft delete all existing rows
	w.logAction(ctx, job, storage.ActionWritingTable, 0, 0, 0,
		fmt.Sprintf("soft deleting all rows in table %s", tableData.TableName))

	if err := w.softDeleteAllRows(ctx, tx, tableData.TableName); err != nil {
		w.logger.Error("soft delete all rows failed", zap.String("table", tableData.TableName), zap.Error(err))
		return nil, fmt.Errorf("soft delete all rows failed: %w", err)
	}

	w.logger.Info("soft deleted all rows", zap.String("table", tableData.TableName))

	// Step 2: Process rows in batches
	w.logAction(ctx, job, storage.ActionWritingTable, len(tableData.Rows), len(tableData.Rows), 0,
		fmt.Sprintf("writing table %s to database %s", tableData.TableName, databaseName))

	columns := w.getWritableColumns(tableData.ColumnTypes)
	rows, duplicateCount := deduplicateRowsByHash(tableData.Rows)
	if duplicateCount > 0 {
		w.logger.Warn("duplicate row hashes removed before upsert",
			zap.String("table", tableData.TableName),
			zap.Int("duplicate_rows", duplicateCount),
			zap.Int("unique_rows", len(rows)),
		)
	}
	totalRowsInserted := 0
	totalRowsUpdated := 0
	totalFailedRecords := 0

	for batchNum := 0; batchNum < len(rows); batchNum += job.BatchWriteSize {
		end := batchNum + job.BatchWriteSize
		if end > len(rows) {
			end = len(rows)
		}

		rowBatch := rows[batchNum:end]
		// batchSize := len(rowBatch)

		// w.logAction(ctx, job, storage.ActionWritingTable, batchSize, 0, 0,
		// 	fmt.Sprintf("writing batch %d-%d to table %s", batchNum, end, tableData.TableName))

		batchResult, err := w.insertOrUpdateBatch(ctx, tx, tableData.TableName, rowBatch, columns)
		if err != nil {
			w.logger.Error("insert or update batch failed",
				zap.String("table", tableData.TableName),
				zap.Int("batch_start", batchNum),
				zap.Int("batch_end", end),
				zap.Error(err))
			w.logBatchError(ctx, job, tableData.TableName, batchNum, end, batchResult, err)
			return batchResult, err
		}

		totalRowsInserted += batchResult.RowsInserted
		totalRowsUpdated += batchResult.RowsUpdated
		totalFailedRecords += batchResult.FailedRecords

		w.logger.Info("batch written",
			zap.String("table", tableData.TableName),
			zap.Int("batch_start", batchNum),
			zap.Int("batch_end", end),
			zap.Int("rows_inserted", batchResult.RowsInserted),
			zap.Int("rows_updated", batchResult.RowsUpdated),
			zap.Int("failed_records", batchResult.FailedRecords),
			zap.String("job_name", job.PipelineName),
			zap.Int("job_id", job.ID),
		)

		// w.logAction(ctx, job, storage.ActionWriteTableCompleted, batchSize,
		// 	batchResult.RowsInserted+batchResult.RowsUpdated, batchResult.FailedRecords,
		// 	fmt.Sprintf("batch %d-%d completed for table %s", batchNum, end, tableData.TableName))
	}

	// Commit the transaction
	if err := tx.Commit(); err != nil {
		w.logger.Error("commit transaction failed", zap.String("table", tableData.TableName), zap.Error(err))
		return nil, fmt.Errorf("commit transaction failed: %w", err)
	}

	w.logAction(ctx, job, storage.ActionWriteTableCompleted, len(rows),
		totalRowsInserted+totalRowsUpdated, totalFailedRecords,
		fmt.Sprintf("table %s written to database %s", tableData.TableName, databaseName))

	w.logger.Info("table written successfully",
		zap.String("table", tableData.TableName),
		zap.Int("rows_inserted", totalRowsInserted),
		zap.Int("rows_updated", totalRowsUpdated),
		zap.Int("failed_records", totalFailedRecords),
		zap.String("job_name", job.PipelineName),
		zap.Int("job_id", job.ID),
	)

	return &model.BatchResult{
		Size:          len(rows),
		RowsInserted:  totalRowsInserted,
		RowsUpdated:   totalRowsUpdated,
		FailedRecords: totalFailedRecords,
	}, nil
}

// deduplicateRowsByHash ensures a single INSERT statement never contains the
// same conflict key more than once. PostgreSQL rejects that case because
// ON CONFLICT DO UPDATE cannot affect one target row twice in one command.
func deduplicateRowsByHash(rows []model.Row) ([]model.Row, int) {
	uniqueRows := make([]model.Row, 0, len(rows))
	seen := make(map[string]struct{}, len(rows))
	duplicateCount := 0

	for _, row := range rows {
		rowHash, ok := row["row_hash"].(string)
		if !ok || rowHash == "" {
			uniqueRows = append(uniqueRows, row)
			continue
		}
		if _, exists := seen[rowHash]; exists {
			duplicateCount++
			continue
		}

		seen[rowHash] = struct{}{}
		uniqueRows = append(uniqueRows, row)
	}

	return uniqueRows, duplicateCount
}

func (w *Service) softDeleteAllRows(ctx context.Context, tx *sql.Tx, tableName string) error {
	query := fmt.Sprintf(`UPDATE "%s" SET deleted_at = NOW() WHERE deleted_at IS NULL`, tableName)
	_, err := tx.ExecContext(ctx, query)
	if err != nil {
		return fmt.Errorf("soft delete query failed: %w", err)
	}
	return nil
}

func (w *Service) getWritableColumns(columnTypes map[string]string) []string {
	columns := make([]string, 0, len(columnTypes))

	for col := range columnTypes {
		if !autoIncrementColumns[col] {
			columns = append(columns, col)
		}
	}

	sort.Strings(columns)
	return columns
}

func (w *Service) insertOrUpdateBatch(
	ctx context.Context,
	tx *sql.Tx,
	tableName string,
	rows []model.Row,
	columns []string,
) (*model.BatchResult, error) {
	query, args, err := w.buildUpsertQuery(tableName, rows, columns)
	if err != nil {
		return nil, fmt.Errorf("build upsert query failed: %w", err)
	}

	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return &model.BatchResult{
			Size:          len(rows),
			RowsInserted:  0,
			RowsUpdated:   0,
			FailedRecords: len(rows),
		}, fmt.Errorf("batch upsert failed: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return &model.BatchResult{
			Size:          len(rows),
			RowsInserted:  0,
			RowsUpdated:   0,
			FailedRecords: len(rows),
		}, fmt.Errorf("rows affected failed: %w", err)
	}

	return &model.BatchResult{
		Size:          len(rows),
		RowsInserted:  int(affected),
		RowsUpdated:   0,
		FailedRecords: 0,
	}, nil
}

func (w *Service) buildUpsertQuery(tableName string, rows []model.Row, columns []string) (string, []interface{}, error) {
	if len(rows) == 0 || len(columns) == 0 {
		return "", nil, fmt.Errorf("rows or columns are empty")
	}

	const maxParams = 65000
	args := make([]interface{}, 0, len(rows)*len(columns))
	var builder strings.Builder

	w.writeQueryHeader(&builder, tableName, columns)

	argIndex := 1
	for i, row := range rows {
		if i > 0 {
			builder.WriteString(", ")
		}
		argIndex = w.writeRowValues(&builder, row, columns, argIndex, &args)

		if argIndex > maxParams {
			w.logger.Warn("maximum number of parameters reached, stopping batch insert query construction")
			return "", nil, fmt.Errorf("maximum number of parameters reached")
		}
	}

	builder.WriteString(" ON CONFLICT (row_hash) DO UPDATE SET updated_at = NOW(), deleted_at = NULL")

	return builder.String(), args, nil
}

func (w *Service) writeQueryHeader(builder *strings.Builder, tableName string, columns []string) {
	builder.WriteString("INSERT INTO ")
	builder.WriteString(fmt.Sprintf(`"%s"`, tableName))
	builder.WriteString(" (")
	builder.WriteString(strings.Join(columns, ", "))
	builder.WriteString(") VALUES ")
}

func (w *Service) writeRowValues(builder *strings.Builder, row model.Row, columns []string, argIndex int, args *[]interface{}) int {
	builder.WriteByte('(')
	for j, col := range columns {
		if j > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString(fmt.Sprintf("$%d", argIndex))
		argIndex++

		val, ok := row[col]
		if !ok {
			*args = append(*args, nil)
		} else {
			*args = append(*args, val)
		}
	}
	builder.WriteByte(')')
	return argIndex
}

func (w *Service) logAction(ctx context.Context, job *storage.PipelineJob, action string, totalRecords, processedRecords, failedRecords int, message string) {
	w.RepoAction.Create(ctx, storage.PipelineAction{
		JobID:            job.ID,
		Action:           action,
		TotalRecords:     totalRecords,
		ProcessedRecords: processedRecords,
		FailedRecords:    failedRecords,
		Message:          message,
	})
}

func (w *Service) logBatchError(ctx context.Context, job *storage.PipelineJob, tableName string, batchStart, batchEnd int, batch *model.BatchResult, err error) {
	if batch == nil {
		batch = &model.BatchResult{
			Size:          batchEnd - batchStart,
			RowsInserted:  0,
			FailedRecords: batchEnd - batchStart,
		}
	}
	w.RepoAction.Create(ctx, storage.PipelineAction{
		JobID:            job.ID,
		Action:           storage.ActionWriteTableFailed,
		TotalRecords:     batch.Size,
		ProcessedRecords: batch.RowsInserted + batch.RowsUpdated,
		FailedRecords:    batch.FailedRecords,
		Message:          fmt.Sprintf("batch %d-%d failed for table %s", batchStart, batchEnd, tableName),
		Details:          map[string]interface{}{"error": err.Error()},
	})
}

func (w *Service) TruncateTablePostgresql(ctx context.Context, databaseName string, tableName string) error {
	db, err := w.dataLayer.GetDatabase(databaseName)
	if err != nil {
		return fmt.Errorf("get database failed: %w", err)
	}

	tableName = strings.ReplaceAll(tableName, `"`, `""`)
	truncateQuery := fmt.Sprintf("TRUNCATE TABLE %s", tableName)

	_, err = db.ExecContext(ctx, truncateQuery)
	if err != nil {
		return fmt.Errorf("truncate table %s failed: %w", tableName, err)
	}

	w.logger.Info("truncated table", zap.String("table_name", tableName))
	return nil
}
