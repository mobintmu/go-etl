package db

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"go_etl/internal/config"

	_ "github.com/jackc/pgx/v5/stdlib"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewPostgresDB(lc fx.Lifecycle, cfg config.DBConfig, name string, logger *zap.Logger) (*sql.DB, error) {
	if cfg.Driver != "postgres" || cfg.Host == "" || cfg.Port <= 0 || cfg.DBName == "" || cfg.User == "" {
		return nil, fmt.Errorf("%s requires a PostgreSQL driver, host, port, database and user", name)
	}
	dsn := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(cfg.User, cfg.Password),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:     "/" + cfg.DBName,
		RawPath:  "/" + url.PathEscape(cfg.DBName),
		RawQuery: "sslmode=disable",
	}

	db, err := sql.Open("pgx", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connect to %s: %w", name, err)
	}
	lc.Append(fx.StopHook(db.Close))
	logger.Info("Connected to PostgreSQL", zap.String("connection", name), zap.String("database", cfg.DBName))
	return db, nil
}
