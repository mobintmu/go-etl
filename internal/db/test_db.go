package db

import (
	"database/sql"
	"fmt"

	"go_etl/internal/config"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewReadTestPG(lc fx.Lifecycle, cfg *config.Config, logger *zap.Logger) (*sql.DB, error) {
	if !cfg.IsTest() || cfg.PostgresReadTest.Driver == "" {
		return nil, nil
	}
	return NewPostgresDB(lc, cfg.PostgresReadTest, "ReadTestDB", logger)
}

func NewWriteTestDB(lc fx.Lifecycle, cfg *config.Config, logger *zap.Logger) (*sql.DB, error) {
	if !cfg.IsTest() {
		return nil, nil
	}
	return NewPostgresDB(lc, cfg.PostgresWriteTest, "WriteTestDB", logger)
}

func NewClickHouseTestDB(lc fx.Lifecycle, cfg *config.Config, logger *zap.Logger) (*sql.DB, error) {
	if !cfg.IsTest() {
		return nil, nil
	}
	if cfg.ClickHouseTest.Driver != "clickhouse" {
		return nil, fmt.Errorf("ClickHouseTestDB requires the clickhouse driver")
	}
	return NewClickHouseDB(lc, cfg.ClickHouseTest, "ClickHouseTestDB", logger)
}
