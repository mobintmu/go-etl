package job

import (
	"go_etl/internal/pipelines/storage"

	"go.uber.org/zap"
)

type Service struct {
	logger *zap.Logger
	repo   *storage.PipelineJobRepository
}

func New(logger *zap.Logger, repo *storage.PipelineJobRepository) *Service {
	return &Service{
		logger: logger,
		repo:   repo,
	}
}
