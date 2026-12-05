package process

import (
	"go_etl/internal/pipelines/mapper"

	"go_etl/internal/pipelines/job"

	"go_etl/internal/datahub/writer"

	"go_etl/internal/datahub/reader"

	"go_etl/internal/config"

	"go.uber.org/zap"
)

type Service struct {
	writer  *writer.Service
	reader  *reader.Service
	mapping *mapper.Service
	logger  *zap.Logger
	jobS    *job.Service
	cfg     *config.Config
}

func New(writer *writer.Service,
	reader *reader.Service,
	mapping *mapper.Service,
	logger *zap.Logger,
	jobs *job.Service,
	cfg *config.Config) *Service {
	return &Service{
		writer:  writer,
		reader:  reader,
		mapping: mapping,
		logger:  logger,
		jobS:    jobs,
		cfg:     cfg,
	}
}
