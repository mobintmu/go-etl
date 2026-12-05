package process

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"go_etl/internal/pipelines/storage"

	"go.uber.org/zap"
)

func (s *Service) Sync(ctx context.Context, jobID int, effectedRow int) error {
	job, err := s.mapping.RepoJob.GetByID(ctx, jobID)
	if err != nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err)
	}
	if job == nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err)
	}
	if !IsWithinETLWindow(job) {
		s.logger.Info("Job is not within ETL window", zap.Int("jobID", jobID))
		return fmt.Errorf("job is not within ETL window")
	}
	// Step 1: Read data from source table
	sourceData, err := s.reader.ReadTable(ctx, job.SourceDatabaseType, job.SourceDatabase, job.SourceTable, jobID, effectedRow, job.Query)
	if err != nil {
		return fmt.Errorf(MessageErrorReadTable, err)
	}
	if sourceData.Count < 1 {
		s.logger.Info("No data to write", zap.Int("rows", sourceData.Count))
		return fmt.Errorf("no data exist for read")
	}

	// Capture memory AFTER and Calculate
	memAfterReading := s.getHeapAllocMiB()
	// Log Read Completion to Database
	s.writer.RepoAction.Create(ctx, storage.PipelineAction{
		JobID:        jobID,
		Action:       storage.ActionReadTableCompleted,
		TotalRecords: sourceData.Count,
		Message: fmt.Sprintf("Read %s completed. Memory used: %.2f MiB",
			job.SourceTable, memAfterReading),
	})

	// calculate memory usage
	// Step 2: Map data using pipeline job mappings
	mappedData, err := s.mapping.MapTableData(ctx, jobID, sourceData)
	if err != nil {
		s.logger.Error("MapTableData failed", zap.Error(err))
		return fmt.Errorf("MapTableData failed: %v", err)
	}
	if mappedData.Count == 0 {
		s.logger.Info("Mapped data is empty", zap.Int("rows", mappedData.Count))
		return fmt.Errorf("mapped data is empty")
	}
	// --- CLEAR SOURCE DATA HERE ---
	sourceData = nil

	// Capture memory AFTER mapping and Calculate
	memAfterMapping := s.getHeapAllocMiB()
	// Log Mapping Completion to Database
	s.writer.RepoAction.Create(ctx, storage.PipelineAction{
		JobID:        jobID,
		Action:       storage.ActionMappingCompleted,
		TotalRecords: mappedData.Count,
		Message: fmt.Sprintf("Mapping completed. Memory used: %.2f MiB",
			memAfterMapping),
	})

	// Step 3: Write mapped data to target table
	batchResult, err := s.writer.WriteTable(ctx, job.TargetDatabase, mappedData, job)
	if err != nil {
		return fmt.Errorf("WriteTable failed: %v", err)
	}
	s.writer.RepoAction.Create(ctx, storage.PipelineAction{
		JobID:            jobID,
		Action:           storage.ActionDone,
		TotalRecords:     batchResult.Size,
		ProcessedRecords: batchResult.RowsInserted + batchResult.RowsUpdated,
		FailedRecords:    batchResult.FailedRecords,
		Message:          fmt.Sprintf("Data sync completed successfully Done. write table %s", job.TargetTable),
	})
	s.logger.Info("Data sync completed successfully",
		zap.Int("rows_Inserted", batchResult.RowsInserted),
		zap.Int("rows_Updated", batchResult.RowsUpdated),
	)
	return nil
}

func IsWithinETLWindow(job *storage.PipelineJob) bool {
	// If no ETL hours are defined, assume it can run anytime
	if job.StartHourETL == nil || job.EndHourETL == nil {
		return true
	}

	currentHour := time.Now().UTC().Hour()

	start := *job.StartHourETL
	end := *job.EndHourETL

	// Scenario 1: Standard Window (e.g., 07:00 - 19:00)
	if start < end {
		return currentHour >= start && currentHour < end
	}

	// Scenario 2: Overnight Window (e.g., 19:00 - 07:00)
	return currentHour >= start || currentHour < end
}

func (s *Service) GenerateMapping(ctx context.Context, jobID int, effectedRow int) (error, string) {
	job, err := s.mapping.RepoJob.GetByID(ctx, jobID)
	if err != nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err), ""
	}
	if job == nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err), ""
	}
	// Step 1: Read data from source table
	sourceData, err := s.reader.ReadTable(ctx, job.SourceDatabaseType, job.SourceDatabase, job.SourceTable, jobID, effectedRow, job.Query)
	if err != nil {
		return fmt.Errorf(MessageErrorReadTable, err), ""
	}
	if sourceData.Count < 1 {
		return fmt.Errorf("no data to write: got %d rows", sourceData.Count), ""
	}
	// step 2: get destination table name
	targetData, err := s.reader.ReadTablePostgresql(ctx, job.TargetDatabase, job.TargetTable, jobID, effectedRow, nil)
	if err != nil {
		return fmt.Errorf(MessageErrorReadTable, err), ""
	}
	// Step 3: Generate mapping between source and target
	mappings, err := s.mapping.GenerateMapping(ctx, jobID, sourceData, targetData)
	if err != nil {
		return fmt.Errorf("GenerateMapping failed: %v", err), ""
	}
	sql := s.mapping.GenerateMappingSQL(jobID, mappings)
	return nil, sql
}

func (s *Service) GenerateMappingFromPostgres(ctx context.Context, jobID int, effectedRow int) (error, string) {
	job, err := s.mapping.RepoJob.GetByID(ctx, jobID)
	if err != nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err), ""
	}
	if job == nil {
		return fmt.Errorf(MessageErrorNoPipelineJob, jobID, err), ""
	}
	// Step 1: Read data from source table
	sourceData, err := s.reader.ReadTablePostgresql(ctx, job.SourceDatabase, job.SourceTable, jobID, effectedRow, job.Query)
	if err != nil {
		return fmt.Errorf(MessageErrorReadTable, err), ""
	}
	if sourceData.Count < 1 {
		return fmt.Errorf("no data to write: got %d rows", sourceData.Count), ""
	}
	// step 2: get destination table name
	targetData, err := s.reader.ReadTablePostgresql(ctx, job.TargetDatabase, job.TargetTable, jobID, effectedRow, nil)
	if err != nil {
		return fmt.Errorf(MessageErrorReadTable, err), ""
	}
	// Step 3: Generate mapping between source and target
	mappings, err := s.mapping.GenerateMapping(ctx, jobID, sourceData, targetData)
	if err != nil {
		return fmt.Errorf("GenerateMapping failed: %v", err), ""
	}
	sql := s.mapping.GenerateMappingSQL(jobID, mappings)
	return nil, sql
}

// StartSyncProcess runs one pass of enabled jobs for the current environment.
func (s *Service) StartSyncProcess(ctx context.Context) error {
	jobList, err := s.jobS.GetAllEnabledJobs(ctx)
	if err != nil {
		return fmt.Errorf("get enabled jobs: %w", err)
	}

	var jobErrors []error
	for _, job := range jobList {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(jobErrors, err)...)
		}
		if job.Env != s.cfg.ENV || !IsWithinETLWindow(&job) {
			continue
		}
		if err := s.Sync(ctx, job.ID, 0); err != nil {
			jobErrors = append(jobErrors, fmt.Errorf("job %d: %w", job.ID, err))
		}
	}
	return errors.Join(jobErrors...)
}

func (s *Service) getHeapAllocMiB() float64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.Alloc) / 1024 / 1024
}
