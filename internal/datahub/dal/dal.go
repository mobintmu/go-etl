// Dal layer for database access
package dal

import (
	"database/sql"
)

type Service struct {
	DBManager *DatabaseManager
}

type DatabaseManager struct {
	Databases map[string]*sql.DB
}

func New(dbManager *DatabaseManager) *Service {
	return &Service{
		DBManager: dbManager,
	}
}
