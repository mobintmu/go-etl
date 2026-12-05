package model

type BatchResult struct {
	Size          int
	RowsInserted  int
	RowsUpdated   int
	FailedRecords int
}
