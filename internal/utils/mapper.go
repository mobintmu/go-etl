package utils

import (
	"fmt"
	"strconv"

	"go_etl/internal/model"
)

func PopulateTableData(tableName string, rows []model.Row, columnTypes map[string]string, jobID int) *model.TableData {
	rowChecksums := make([]model.RowChecksum, len(rows))

	for i, row := range rows {
		hash, _ := row["row_hash"].(string)
		checksum, _ := row["__row_checksum__"].(string)
		row["job_id"] = jobID

		var fieldNames []string
		for key := range row {
			if key != "__row_hash__" && key != "__row_checksum__" {
				fieldNames = append(fieldNames, key)
			}
		}
		// Parse string to uint64 first (ParseUint returns uint64)
		hashUint, err := strconv.ParseUint(hash, 16, 64) // base 16, up to 64 bits
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return nil
		}

		rowChecksums[i] = model.RowChecksum{
			Hash:       hashUint,
			Checksum:   checksum,
			FieldNames: fieldNames,
			FieldCount: len(fieldNames),
		}
	}

	return &model.TableData{
		TableName:    tableName,
		Rows:         rows,
		Count:        len(rows),
		ColumnTypes:  columnTypes,
		RowChecksums: rowChecksums,
	}
}
