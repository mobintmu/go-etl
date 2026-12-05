package writer

import (
	"testing"

	"go_etl/internal/model"
)

func TestDeduplicateRowsByHash(t *testing.T) {
	first := model.Row{"row_hash": "same-hash", "user_email": "user@example.com"}
	duplicate := model.Row{"row_hash": "same-hash", "user_email": "user@example.com"}
	second := model.Row{"row_hash": "other-hash", "user_email": "other@example.com"}
	missingHash := model.Row{"user_email": "missing@example.com"}

	rows, duplicateCount := deduplicateRowsByHash([]model.Row{
		first,
		duplicate,
		second,
		missingHash,
	})

	if duplicateCount != 1 {
		t.Fatalf("expected 1 duplicate, got %d", duplicateCount)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	if rows[0]["row_hash"] != "same-hash" {
		t.Fatalf("expected the first row for a hash to be retained")
	}
	if rows[1]["row_hash"] != "other-hash" {
		t.Fatalf("expected unique hashes to retain their input order")
	}
	if _, ok := rows[2]["row_hash"]; ok {
		t.Fatalf("expected a row without row_hash to be retained")
	}
}
