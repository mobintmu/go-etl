//go:build e2e

package test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"go_etl/internal/app"
	"go_etl/internal/config"
	"go_etl/internal/db"
	"go_etl/internal/pipelines/storage"
	"go_etl/internal/process"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

const sampleSize = 1000

func TestSamplePipeline(t *testing.T) {
	configPath := "../.env"
	if _, err := os.Stat(configPath); errors.Is(err, os.ErrNotExist) {
		configPath = "../.env.example"
	}
	cfg, err := config.LoadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ENV = "test"
	cfg.HTTPPort = 0

	var databases db.DBGroup
	var engine *gin.Engine
	var pipeline *process.Service
	application := fx.New(
		app.FXOption(),
		fx.Replace(cfg),
		fx.Populate(&databases, &engine, &pipeline),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := application.Stop(stopCtx); err != nil {
			t.Error(err)
		}
	})

	for _, endpoint := range []string{"/health", "/ready", "/live"} {
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, endpoint, nil))
		if response.Code != http.StatusOK || response.Body.String() != `{"status":"OK"}` {
			t.Errorf("%s returned %d %s", endpoint, response.Code, response.Body.String())
		}
	}

	var version int
	var dirty bool
	if err := databases.WriteAggregateDB.QueryRowContext(ctx, `SELECT version, dirty FROM schema_migrations`).Scan(&version, &dirty); err != nil {
		t.Fatal(err)
	}
	if version != 1 || dirty {
		t.Fatalf("migration version = %d, dirty = %t, want clean version 1", version, dirty)
	}

	var sourceCount uint64
	if err := databases.ClickHouseTestDB.QueryRowContext(ctx, `SELECT count() FROM sample_input`).Scan(&sourceCount); err != nil {
		t.Fatal(err)
	}
	if sourceCount != sampleSize {
		t.Fatalf("ClickHouse rows = %d, want %d", sourceCount, sampleSize)
	}

	var jobID int
	if err := databases.WriteAggregateDB.QueryRowContext(ctx, `
		SELECT id FROM pipeline_jobs
		WHERE pipeline_name = 'sample_pipeline' AND env = 'test'
		  AND source_database = 'ClickHouseTestDB' AND source_table = 'sample_input'
		  AND target_database = 'WriteTestDB' AND target_table = 'sample_output'
	`).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	before := completedActions(t, ctx, databases.WriteAggregateDB, jobID)
	for run := 1; run <= 2; run++ {
		if err := pipeline.StartSyncProcess(ctx); err != nil {
			t.Fatalf("pipeline run %d: %v", run, err)
		}
		assertSampleOutput(t, ctx, databases.WriteTestDB, jobID)
	}
	if after := completedActions(t, ctx, databases.WriteAggregateDB, jobID); after != before+2 {
		t.Errorf("successful actions = %d, want %d", after, before+2)
	}

}

func completedActions(t *testing.T, ctx context.Context, db *sql.DB, jobID int) int {
	t.Helper()
	var count int
	err := db.QueryRowContext(ctx, `
		SELECT count(*) FROM pipeline_actions
		WHERE job_id = $1 AND action = $2 AND processed_records = $3 AND failed_records = 0
	`, jobID, storage.ActionDone, sampleSize).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	return count
}

func assertSampleOutput(t *testing.T, ctx context.Context, db *sql.DB, jobID int) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `
		SELECT label, amount, job_id, deleted_at IS NULL FROM sample_output ORDER BY label
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		count++
		var label string
		var amount float64
		var gotJobID int
		var active bool
		if err := rows.Scan(&label, &amount, &gotJobID, &active); err != nil {
			t.Fatal(err)
		}
		if label != fmt.Sprintf("item-%04d", count) || amount != float64(count) || gotJobID != jobID || !active {
			t.Fatalf("unexpected output row %d: label=%q amount=%v job=%d active=%t", count, label, amount, gotJobID, active)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != sampleSize {
		t.Fatalf("PostgreSQL rows = %d, want %d", count, sampleSize)
	}
}
