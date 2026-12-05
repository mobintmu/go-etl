package job

import (
	"context"

	"go_etl/internal/pipelines/storage"
)

func (s *Service) GetJob(id int, ctx context.Context) (*storage.PipelineJob, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *Service) GetJobByName(name string, ctx context.Context) (*storage.PipelineJob, error) {
	return s.repo.GetByName(ctx, name)
}

func (s *Service) GetAllEnabledJobs(ctx context.Context) ([]storage.PipelineJob, error) {
	return s.repo.GetAllEnabled(ctx)
}

func (s *Service) DeleteJob(id int, ctx context.Context) error {
	return s.repo.Delete(ctx, id)
}

func (s *Service) CreateJob(ctx context.Context, job storage.PipelineJob) (*storage.PipelineJob, error) {
	return s.repo.Create(ctx, job)
}

func (s *Service) UpdateJob(ctx context.Context, job storage.PipelineJob) (*storage.PipelineJob, error) {
	return s.repo.Update(ctx, job)
}

func (s *Service) CountEnabledJobs(ctx context.Context) (int, error) {
	return s.repo.CountEnabled(ctx)
}
