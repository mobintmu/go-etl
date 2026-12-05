package mapper

import (
	"go_etl/internal/pipelines/storage"

	"go_etl/internal/pipelines/mapper/transformer"

	"go.uber.org/zap"
)

type Service struct {
	logger     *zap.Logger
	repoMap    *storage.PipelineMapRepository
	RepoJob    *storage.PipelineJobRepository
	transform  *transformer.TransformerFactory
	repoAction *storage.PipelineActionRepository
}

func New(logger *zap.Logger,
	repoMap *storage.PipelineMapRepository,
	repoJob *storage.PipelineJobRepository,
	repoAction *storage.PipelineActionRepository) *Service {
	return &Service{
		logger:     logger,
		repoMap:    repoMap,
		RepoJob:    repoJob,
		repoAction: repoAction,
		transform:  transformer.NewTransformerFactory(),
	}
}

// TypeMapping defines how to transform between source and target types
type TypeMapping struct {
	SourceType  string
	TargetType  string
	Transformer string
}

// TypeTransformationRule defines how to transform between source and target types
type TypeTransformationRule struct {
	SourceType      string
	TargetType      string
	TransformerName string
}

// typeTransformationRules defines all type transformation mappings
var typeTransformationRules = []TypeTransformationRule{
	// Identity mappings - same type conversions
	{SourceType: "ibfloat", TargetType: "float8", TransformerName: "identity"},
	{SourceType: "float8", TargetType: "float8", TransformerName: "identity"},
	{SourceType: "int", TargetType: "int", TransformerName: "identity"},
	{SourceType: "number", TargetType: "int4", TransformerName: "identity"},
	{SourceType: "number", TargetType: "int8", TransformerName: "identity"},
	{SourceType: "number", TargetType: "float8", TransformerName: "identity"},
	{SourceType: "varchar", TargetType: "varchar", TransformerName: "identity"},
	{SourceType: "text", TargetType: "text", TransformerName: "identity"},
	{SourceType: "date", TargetType: "date", TransformerName: "identity"},
	{SourceType: "timestamptz", TargetType: "timestamptz", TransformerName: "identity"},
	{SourceType: "ibfloat", TargetType: "int4", TransformerName: "identity"},

	// Numeric conversions
	{SourceType: "ibdouble", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "ibint", TargetType: "int", TransformerName: "cast_to_int"},
	{SourceType: "float4", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "numeric", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "ibdouble", TargetType: "double precision", TransformerName: "cast_to_double"},

	// String conversions
	{SourceType: "nchar", TargetType: "varchar", TransformerName: "trim_and_cast"},
	{SourceType: "nchar", TargetType: "text", TransformerName: "trim_and_cast"},
	{SourceType: "char", TargetType: "varchar", TransformerName: "trim_and_cast"},
	{SourceType: "char", TargetType: "text", TransformerName: "trim_and_cast"},
	{SourceType: "nvarchar", TargetType: "varchar", TransformerName: "cast_to_varchar"},
	{SourceType: "nvarchar", TargetType: "text", TransformerName: "cast_to_varchar"},
	{SourceType: "string", TargetType: "varchar", TransformerName: "identity"},
	{SourceType: "string", TargetType: "text", TransformerName: "identity"},

	// Date/Timestamp conversions
	{SourceType: "date", TargetType: "timestamp", TransformerName: "date_to_timestamptz"},
	{SourceType: "date", TargetType: "timestamptz", TransformerName: "date_to_timestamptz"},
	{SourceType: "timestamp", TargetType: "timestamp", TransformerName: "cast_to_timestamptz"},
	{SourceType: "timestamp", TargetType: "timestamptz", TransformerName: "cast_to_timestamptz"},
	{SourceType: "timestampdty", TargetType: "timestamp", TransformerName: "cast_to_timestamptz"},
	{SourceType: "timestampdty", TargetType: "timestamptz", TransformerName: "cast_to_timestamptz"},
	{SourceType: "nchar", TargetType: "timestamp", TransformerName: "cast_to_timestamptz"},
	{SourceType: "nchar", TargetType: "timestamptz", TransformerName: "cast_to_timestamptz"},
	{SourceType: "varchar", TargetType: "timestamp", TransformerName: "cast_to_timestamptz"},
	{SourceType: "varchar", TargetType: "timestamptz", TransformerName: "cast_to_timestamptz"},

	// Numeric to String conversions
	{SourceType: "ibdouble", TargetType: "varchar", TransformerName: "cast_to_varchar"},
	{SourceType: "float8", TargetType: "varchar", TransformerName: "cast_to_varchar"},
	{SourceType: "int", TargetType: "varchar", TransformerName: "cast_to_varchar"},

	// String to Numeric conversions
	{SourceType: "varchar", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "text", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "varchar", TargetType: "int", TransformerName: "cast_to_int"},
	{SourceType: "text", TargetType: "int", TransformerName: "cast_to_int"},
	{SourceType: "longvarchar", TargetType: "text", TransformerName: "cast_to_varchar"},
	{SourceType: "longvarchar", TargetType: "varchar", TransformerName: "cast_to_varchar"},

	// String to Numeric conversions
	{SourceType: "varchar", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "text", TargetType: "float8", TransformerName: "cast_to_double"},
	{SourceType: "varchar", TargetType: "int", TransformerName: "cast_to_int"},
	{SourceType: "text", TargetType: "int", TransformerName: "cast_to_int"},
	{SourceType: "nchar", TargetType: "float8", TransformerName: "cast_to_double"},

	// Binary conversions (NEW)
	{SourceType: "longraw", TargetType: "bytea", TransformerName: "cast_to_bytes"},
	{SourceType: "raw", TargetType: "bytea", TransformerName: "cast_to_bytes"},
	{SourceType: "varbinary", TargetType: "bytea", TransformerName: "cast_to_bytes"},
	{SourceType: "bytea", TargetType: "bytea", TransformerName: "identity"},

	// Binary to hex string conversions (if needed)
	{SourceType: "longraw", TargetType: "varchar", TransformerName: "cast_to_hex_string"},
	{SourceType: "raw", TargetType: "varchar", TransformerName: "cast_to_hex_string"},
	{SourceType: "longraw", TargetType: "text", TransformerName: "cast_to_hex_string"},
}
