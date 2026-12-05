package model

// Row represents a single database row as a map of field name to value
type Row map[string]interface{}

// ColumnTypeInfo holds column metadata
type ColumnTypeInfo struct {
	Name     string
	TypeName string
	Index    int
}

// TableData holds data and metadata for a database table, ColumnTypes maps column names to their database type names
type TableData struct {
	TableName    string
	Rows         []Row
	Count        int
	ColumnTypes  map[string]string
	RowChecksums []RowChecksum
}

// RowChecksum represents the checksum information for a single row
type RowChecksum struct {
	Hash       uint64
	Checksum   string
	FieldNames []string
	FieldCount int
}

// HasRows returns true if the table contains any rows
func (td *TableData) HasRows() bool {
	return len(td.Rows) > 0
}
