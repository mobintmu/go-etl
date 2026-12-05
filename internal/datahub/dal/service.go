package dal

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

const ErrorIteratingOverColumns = "error iterating over columns: %w"

// GetDatabase returns a sql.DB by database name
func (d *Service) GetDatabase(databaseName string) (*sql.DB, error) {
	database, exists := d.DBManager.Databases[databaseName]
	if !exists {
		return nil, fmt.Errorf("database %q not found. Available databases: %v", databaseName, d.GetAvailableDatabases())
	}
	if database == nil {
		return nil, fmt.Errorf("database %q is not initialized", databaseName)
	}
	return database, nil
}

// GetAvailableDatabases returns a list of available database names
func (d *Service) GetAvailableDatabases() []string {
	names := make([]string, 0, len(d.DBManager.Databases))
	for name := range d.DBManager.Databases {
		names = append(names, name)
	}
	return names
}

// GetTables returns a list of table names from the specified database
func (d *Service) GetTables(ctx context.Context, databaseName string) ([]string, error) {
	db, err := d.GetDatabase(databaseName)
	if err != nil {
		return nil, err
	}

	query := `
		SELECT table_name 
		FROM information_schema.tables 
		WHERE table_schema = 'public' 
		AND table_type = 'BASE TABLE'
		ORDER BY table_name
	`

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query tables from %q: %w", databaseName, err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var tableName string
		if err := rows.Scan(&tableName); err != nil {
			return nil, fmt.Errorf("failed to scan table name: %w", err)
		}
		tables = append(tables, tableName)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over tables: %w", err)
	}

	return tables, nil
}

func (d *Service) IsTableExist(ctx context.Context, databaseName, tableName string) (bool, error) {
	db, err := d.GetDatabase(databaseName)
	if err != nil {
		return false, err
	}
	query := `
		SELECT EXISTS (
			SELECT 1 
			FROM information_schema.tables 
			WHERE table_schema = 'public' 
			AND table_name = $1
		)
	`
	var exists bool
	err = db.QueryRowContext(ctx, query, tableName).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check existence of table %q: %w", tableName, err)
	}
	return exists, nil
}

// GetTableColumns returns a list of column names for a specific table
func (d *Service) GetTableColumns(ctx context.Context, databaseName, tableName string) ([]string, error) {
	db, err := d.GetDatabase(databaseName)
	if err != nil {
		return nil, err
	}

	query := `
		SELECT column_name 
		FROM information_schema.columns 
		WHERE table_schema = 'public' 
		AND table_name = $1
		ORDER BY ordinal_position
	`

	rows, err := db.QueryContext(ctx, query, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to query columns for table %q: %w", tableName, err)
	}
	defer rows.Close()

	var columns []string
	for rows.Next() {
		var columnName string
		if err := rows.Scan(&columnName); err != nil {
			return nil, fmt.Errorf("failed to scan column name: %w", err)
		}
		columns = append(columns, columnName)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf(ErrorIteratingOverColumns, err)
	}

	return columns, nil
}

func (d *Service) IsTableColumnsExist(ctx context.Context,
	databaseName,
	tableName string,
	columnNames []string) (map[string]bool, []string, []string, error) {

	db, err := d.GetDatabase(databaseName)
	if err != nil {
		return nil, nil, nil, err
	}

	existingColumns, err := d.fetchTableColumns(ctx, db, tableName)
	if err != nil {
		return nil, nil, nil, err
	}

	result := d.mapColumnExistence(columnNames, existingColumns)
	notExistColumns := d.findMissingColumns(columnNames, existingColumns)
	extraColumns := d.findExtraColumns(columnNames, existingColumns)

	return result, notExistColumns, extraColumns, nil
}

func (d *Service) fetchTableColumns(ctx context.Context, db *sql.DB, tableName string) (map[string]bool, error) {
	query := `
		SELECT column_name 
		FROM information_schema.columns 
		WHERE table_schema = 'public' 
		AND table_name = $1
	`
	rows, err := db.QueryContext(ctx, query, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to query columns for table %q: %w", tableName, err)
	}
	defer rows.Close()

	columns := make(map[string]bool)
	for rows.Next() {
		var columnName string
		if err := rows.Scan(&columnName); err != nil {
			return nil, fmt.Errorf("failed to scan column name: %w", err)
		}
		columns[columnName] = true
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf(ErrorIteratingOverColumns, err)
	}

	return columns, nil
}

func (d *Service) mapColumnExistence(columnNames []string, existingColumns map[string]bool) map[string]bool {
	result := make(map[string]bool, len(columnNames))
	for _, col := range columnNames {
		result[col] = existingColumns[col]
	}
	return result
}

func (d *Service) findMissingColumns(columnNames []string, existingColumns map[string]bool) []string {
	var missing []string
	for _, col := range columnNames {
		if !existingColumns[col] {
			missing = append(missing, col)
		}
	}
	return missing
}

func (d *Service) findExtraColumns(columnNames []string, existingColumns map[string]bool) []string {
	inputColsSet := make(map[string]bool, len(columnNames))
	for _, col := range columnNames {
		inputColsSet[col] = true
	}

	var extra []string
	for col := range existingColumns {
		if !inputColsSet[col] {
			extra = append(extra, col)
		}
	}
	return extra
}

// ColumnInfo holds column metadata
type ColumnInfo struct {
	Name     string
	DataType string
}

// getTableColumnsWithTypes retrieves column names and their data types from the database
func (d *Service) getTableColumnsWithTypes(ctx context.Context, db *sql.DB, tableName string) ([]ColumnInfo, error) {
	query := `
		SELECT column_name, data_type
		FROM information_schema.columns 
		WHERE table_schema = 'public' 
		AND table_name = $1
		ORDER BY ordinal_position
	`

	rows, err := db.QueryContext(ctx, query, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to query columns: %w", err)
	}
	defer rows.Close()

	var columns []ColumnInfo
	for rows.Next() {
		var col ColumnInfo
		if err := rows.Scan(&col.Name, &col.DataType); err != nil {
			return nil, fmt.Errorf("failed to scan column info: %w", err)
		}
		columns = append(columns, col)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf(ErrorIteratingOverColumns, err)
	}

	return columns, nil
}

// buildDynamicQueryFromDatabase constructs SELECT statement from actual database columns
func (d *Service) buildDynamicQueryFromDatabase(ctx context.Context, db *sql.DB, tableName string) (string, []ColumnInfo, error) {
	columns, err := d.getTableColumnsWithTypes(ctx, db, tableName)
	if err != nil {
		return "", nil, err
	}

	if len(columns) == 0 {
		return "", nil, fmt.Errorf("no columns found in table %q", tableName)
	}

	// Build SELECT statement with all columns
	var columnNames []string
	for _, col := range columns {
		columnNames = append(columnNames, col.Name)
	}

	query := fmt.Sprintf("SELECT %s FROM %s", strings.Join(columnNames, ", "), tableName)
	return query, columns, nil
}
