package db

import (
	"database/sql"

	"go.uber.org/fx"
)

type DBGroup struct {
	fx.In

	WriteAggregateDB *sql.DB `name:"WriteAggregateDB"`
	ReadTestDB       *sql.DB `name:"ReadTestDB"`
	WriteTestDB      *sql.DB `name:"WriteTestDB"`
	ClickHouseTestDB *sql.DB `name:"ClickHouseTestDB"`
}
