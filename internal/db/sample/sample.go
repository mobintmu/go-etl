// Package sample prepares the synthetic ClickHouse-to-PostgreSQL pipeline.
package sample

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"go_etl/internal/config"
	"go_etl/internal/db"
)

//go:embed clickhouse.sql
var sourceSchema string

//go:embed rows.sql
var sourceRows string

//go:embed postgres.sql
var targetSchema string

//go:embed pipeline.sql
var pipeline string

func Prepare(cfg *config.Config, dbs db.DBGroup) error {
	if !cfg.IsTest() {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	metadata, err := dbs.WriteAggregateDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("start sample setup: %w", err)
	}
	defer metadata.Rollback()

	// Serialize sample setup across apps using the same metadata database.
	if _, err := metadata.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext('go_etl.sample_pipeline'))"); err != nil {
		return fmt.Errorf("lock sample setup: %w", err)
	}
	if _, err := dbs.ClickHouseTestDB.ExecContext(ctx, sourceSchema); err != nil {
		return fmt.Errorf("create ClickHouse sample table: %w", err)
	}
	if _, err := dbs.ClickHouseTestDB.ExecContext(ctx, sourceRows); err != nil {
		return fmt.Errorf("seed ClickHouse sample rows: %w", err)
	}
	if _, err := dbs.WriteTestDB.ExecContext(ctx, targetSchema); err != nil {
		return fmt.Errorf("create PostgreSQL sample table: %w", err)
	}
	if _, err := metadata.ExecContext(ctx, pipeline); err != nil {
		return fmt.Errorf("register sample pipeline: %w", err)
	}
	return metadata.Commit()
}
