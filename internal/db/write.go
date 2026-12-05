package db

import (
	"database/sql"

	"go_etl/internal/config"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewAggregateDB(lc fx.Lifecycle, c *config.Config, logger *zap.Logger) (*sql.DB, error) {
	return NewPostgresDB(lc, c.PostgresWrite, "WriteAggregateDB", logger)
}
