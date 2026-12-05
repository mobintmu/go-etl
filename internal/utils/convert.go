package utils

import (
	"fmt"
	"strconv"
	"time"
)

// ConvertValue converts a database value to appropriate Go type based on database type name
func ConvertValue(val interface{}, dbTypeName string) interface{} {
	// Handle NULL values
	if val == nil {
		return nil
	}

	// Normalize database type name (handle variations like "int4", "int8", etc.)
	dbTypeName = normalizeTypeName(dbTypeName)

	switch dbTypeName {
	case "INT", "INT2", "INT4", "SMALLINT":
		return convertToInt64(val)

	case "INT8", "BIGINT":
		if i64, ok := val.(int64); ok {
			return i64
		}
		return val

	case "FLOAT4", "FLOAT8", "NUMERIC", "DECIMAL":
		return convertToFloat64(val)

	case "BOOL", "BOOLEAN":
		return convertToBool(val)

	case "TEXT", "VARCHAR", "CHAR", "STRING":
		return convertToString(val)

	case "TIMESTAMP", "TIMESTAMPTZ", "DATETIME", "DATE", "TIME":
		return convertToTime(val)

	case "BYTEA", "BLOB", "BINARY":
		if b, ok := val.([]byte); ok {
			return b
		}
		return val

	case "JSON", "JSONB":
		// Keep as is or parse later based on your needs
		return val

	default:
		// Fallback: convert byte arrays to strings
		if b, ok := val.([]byte); ok {
			return string(b)
		}
		return val
	}
}

// normalizeTypeName normalizes database type names across different databases
func normalizeTypeName(dbTypeName string) string {
	typeMap := map[string]string{
		"integer":                     "INT",
		"int":                         "INT",
		"int4":                        "INT4",
		"int2":                        "INT2",
		"smallint":                    "INT2",
		"int8":                        "INT8",
		"bigint":                      "INT8",
		"serial":                      "INT",
		"bigserial":                   "INT8",
		"real":                        "FLOAT4",
		"double precision":            "FLOAT8",
		"float":                       "FLOAT8",
		"float4":                      "FLOAT4",
		"float8":                      "FLOAT8",
		"numeric":                     "NUMERIC",
		"decimal":                     "DECIMAL",
		"boolean":                     "BOOL",
		"bool":                        "BOOL",
		"text":                        "TEXT",
		"varchar":                     "VARCHAR",
		"char":                        "CHAR",
		"string":                      "STRING",
		"timestamp":                   "TIMESTAMP",
		"timestamp without time zone": "TIMESTAMP",
		"timestamp with time zone":    "TIMESTAMPTZ",
		"timestamptz":                 "TIMESTAMPTZ",
		"datetime":                    "DATETIME",
		"date":                        "DATE",
		"time":                        "TIME",
		"bytea":                       "BYTEA",
		"blob":                        "BLOB",
		"binary":                      "BINARY",
		"json":                        "JSON",
		"jsonb":                       "JSONB",
	}

	if normalized, exists := typeMap[dbTypeName]; exists {
		return normalized
	}
	return dbTypeName
}

// convertToInt64 converts various types to int64
func convertToInt64(val interface{}) int64 {
	switch v := val.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case int32:
		return int64(v)
	case int16:
		return int64(v)
	case float64:
		return int64(v)
	case float32:
		return int64(v)
	case string:
		if i, err := strconv.ParseInt(v, 10, 64); err == nil {
			return i
		}
	case []byte:
		if i, err := strconv.ParseInt(string(v), 10, 64); err == nil {
			return i
		}
	}
	return 0
}

// convertToFloat64 converts various types to float64
func convertToFloat64(val interface{}) float64 {
	switch v := val.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int64:
		return float64(v)
	case int:
		return float64(v)
	case string:
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	case []byte:
		if f, err := strconv.ParseFloat(string(v), 64); err == nil {
			return f
		}
	}
	return 0.0
}

// convertToString converts various types to string
func convertToString(val interface{}) string {
	switch v := val.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprintf("%v", v)
	}
}

// convertToBool converts various types to bool
func convertToBool(val interface{}) bool {
	switch v := val.(type) {
	case bool:
		return v
	case int64:
		return v != 0
	case int:
		return v != 0
	case string:
		return v == "true" || v == "1" || v == "yes" || v == "t"
	case []byte:
		s := string(v)
		return s == "true" || s == "1" || s == "yes" || s == "t"
	}
	return false
}

// convertToTime converts various types to time.Time
func convertToTime(val interface{}) time.Time {
	switch v := val.(type) {
	case time.Time:
		return v
	case string:
		// Try common time formats
		formats := []string{
			time.RFC3339,
			time.RFC3339Nano,
			"2006-01-02 15:04:05",
			"2006-01-02",
			time.RFC1123,
		}
		for _, format := range formats {
			if t, err := time.Parse(format, v); err == nil {
				return t
			}
		}
	case []byte:
		return convertToTime(string(v))
	}
	return time.Time{}
}
