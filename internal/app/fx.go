package app

import (
	"context"
	"time"

	"go_etl/internal/config"
	"go_etl/internal/datahub/reader"
	"go_etl/internal/datahub/writer"
	"go_etl/internal/db"
	"go_etl/internal/db/migrate"
	"go_etl/internal/db/sample"
	"go_etl/internal/logger"
	"go_etl/internal/pipelines/job"
	"go_etl/internal/pipelines/mapper"
	"go_etl/internal/pipelines/storage"
	"go_etl/internal/process"
	"go_etl/internal/server"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewApp() *fx.App {
	return fx.New(FXOption(), fx.Invoke(startPipelineRunner))
}

func FXOption() fx.Option {
	return fx.Options(
		fx.Provide(
			config.NewConfig,
			logger.NewLogger,
			server.NewGinEngine,
			server.CreateHTTPServer,
			fx.Annotate(db.NewAggregateDB, fx.ResultTags(`name:"WriteAggregateDB"`)),
			fx.Annotate(db.NewReadTestPG, fx.ResultTags(`name:"ReadTestDB"`)),
			fx.Annotate(db.NewWriteTestDB, fx.ResultTags(`name:"WriteTestDB"`)),
			fx.Annotate(db.NewClickHouseTestDB, fx.ResultTags(`name:"ClickHouseTestDB"`)),
			reader.New,
			writer.New,
			mapper.New,
			job.New,
			process.New,
			storage.NewPipelineMapRepository,
			storage.NewPipelineJobRepository,
			storage.NewPipelineActionRepository,
		),
		fx.Invoke(
			logger.RegisterLoggerLifecycle,
			migrate.Run,
			sample.Prepare,
			server.RegisterRoutes,
			server.StartHTTPServer,
		),
	)
}

func startPipelineRunner(lc fx.Lifecycle, svc *process.Service, logger *zap.Logger) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go func() {
				defer close(done)
				ticker := time.NewTicker(30 * time.Second)
				defer ticker.Stop()
				for {
					if err := svc.StartSyncProcess(ctx); err != nil && ctx.Err() == nil {
						logger.Error("ETL pass failed", zap.Error(err))
					}
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
					}
				}
			}()
			return nil
		},
		OnStop: func(stopCtx context.Context) error {
			cancel()
			select {
			case <-done:
				return nil
			case <-stopCtx.Done():
				return stopCtx.Err()
			}
		},
	})
}
