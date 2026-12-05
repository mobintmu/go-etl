package writer

import (
	"database/sql"

	"go_etl/internal/config"
	"go_etl/internal/datahub/dal"
	"go_etl/internal/db"

	"go_etl/internal/pipelines/storage"

	"go.uber.org/zap"
)

type Service struct {
	DBManager  *dal.DatabaseManager
	logger     *zap.Logger
	dataLayer  *dal.Service
	RepoAction *storage.PipelineActionRepository
}

func NewDatabaseManager(
	cfg *config.Config,
	writeTestDB *sql.DB,
) *dal.DatabaseManager {
	dbs := map[string]*sql.DB{}
	if cfg.IsTest() {
		dbs["WriteTestDB"] = writeTestDB
	}
	return &dal.DatabaseManager{
		Databases: dbs,
	}
}

func New(dbs db.DBGroup,
	repoAction *storage.PipelineActionRepository,
	cfg *config.Config,
	logger *zap.Logger) *Service {
	w := &Service{
		logger:     logger,
		RepoAction: repoAction,
	}
	w.DBManager = NewDatabaseManager(
		cfg,
		dbs.WriteTestDB,
	)
	w.dataLayer = dal.New(w.DBManager)
	return w
}
