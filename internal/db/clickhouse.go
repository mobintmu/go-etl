package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go_etl/internal/config"

	"github.com/ClickHouse/clickhouse-go/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewClickHouseDB(
	lc fx.Lifecycle,
	cfg config.DBConfig,
	name string,
	logger *zap.Logger,
) (*sql.DB, error) {
	logger.Info("Connecting to ClickHouse database",
		zap.String("db_name", name),
		zap.String("host", cfg.Host),
		zap.Int("port", cfg.Port),
		zap.String("database", cfg.DBName),
	)

	db := clickhouse.OpenDB(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)},
		Auth: clickhouse.Auth{
			Database: cfg.DBName,
			Username: cfg.User,
			Password: cfg.Password,
		},
		Protocol:    clickhouse.Native,
		DialTimeout: 90 * time.Second,
	})

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping %s: %w", name, err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)

	lc.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			logger.Info("Closing ClickHouse connection", zap.String("db_name", name))
			return db.Close()
		},
	})

	logger.Info("Connected to ClickHouse", zap.String("db_name", name))
	return db, nil
}
