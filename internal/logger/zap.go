package logger

import (
	"context"
	"strings"

	"go_etl/internal/config"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewLogger(appConfig *config.Config) (*zap.Logger, error) {
	cfg := zap.NewProductionConfig()
	cfg.OutputPaths = []string{"stdout"}
	if appConfig.LogLevel != "" {
		if err := cfg.Level.UnmarshalText([]byte(appConfig.LogLevel)); err != nil {
			return nil, err
		}
	}
	return cfg.Build()
}

func RegisterLoggerLifecycle(lc fx.Lifecycle, log *zap.Logger) {
	lc.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			log.Info("⏹️ On Stop Logger Life cycle ⏹️")
			if err := log.Sync(); err != nil && !isIgnorableSyncError(err) {
				return err
			}
			return nil
		},
	})
}

func isIgnorableSyncError(err error) bool {
	return strings.Contains(err.Error(), "invalid argument") ||
		strings.Contains(err.Error(), "bad file descriptor")
}
