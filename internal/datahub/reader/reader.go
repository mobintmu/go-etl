package reader

import (
	"database/sql"

	"go_etl/internal/config"

	"go_etl/internal/pipelines/storage"

	"go_etl/internal/db"

	"go_etl/internal/datahub/dal"

	"go.uber.org/zap"
)

type Service struct {
	DBManager  *dal.DatabaseManager
	logger     *zap.Logger
	DataLayer  *dal.Service
	repoAction *storage.PipelineActionRepository
}

func NewDatabaseManager(cfg *config.Config, dbs db.DBGroup) *dal.DatabaseManager {
	dbMap := map[string]*sql.DB{}
	if cfg.IsTest() {
		if dbs.ReadTestDB != nil {
			dbMap["ReadTestDB"] = dbs.ReadTestDB
		}
		dbMap["WriteTestDB"] = dbs.WriteTestDB
		if dbs.ClickHouseTestDB != nil {
			dbMap["ClickHouseTestDB"] = dbs.ClickHouseTestDB
		}
	}
	return &dal.DatabaseManager{
		Databases: dbMap,
	}
}

func New(dbs db.DBGroup, repoAction *storage.PipelineActionRepository, cfg *config.Config, logger *zap.Logger) *Service {
	r := &Service{
		logger:     logger,
		repoAction: repoAction,
	}
	r.DBManager = NewDatabaseManager(cfg, dbs)
	r.DataLayer = dal.New(r.DBManager)
	return r
}
