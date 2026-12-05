package transformer

import (
	"encoding/hex"
	"fmt"
	"strings"
)

// IdentityTransformer returns the first value as-is
type IdentityTransformer struct{}

func (t *IdentityTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) > 0 {
		return values[0], nil
	}
	return nil, nil
}

// ConcatenateTransformer concatenates all values with a delimiter
type ConcatenateTransformer struct {
	Delimiter string
}

func (t *ConcatenateTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(values))
	for _, v := range values {
		if v != nil {
			parts = append(parts, fmt.Sprintf("%v", v))
		}
	}
	return strings.Join(parts, t.Delimiter), nil
}

// AggregateJSONTransformer aggregates values into a JSON object
type AggregateJSONTransformer struct {
	Keys []string
}

func (t *AggregateJSONTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) != len(t.Keys) {
		return nil, fmt.Errorf("aggregate_to_json requires %d values, got %d", len(t.Keys), len(values))
	}
	result := make(map[string]interface{})
	for i, key := range t.Keys {
		result[key] = values[i]
	}
	return result, nil
}

// CastDoubleTransformer casts the first value to float64
type CastDoubleTransformer struct{}

func (t *CastDoubleTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}
	return toFloat64(values[0])
}

// CastToIntTransformer casts the first value to int64
type CastToIntTransformer struct{}

func (t *CastToIntTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}
	return toInt64(values[0])
}

// TrimAndCastTransformer trims whitespace and casts value to string
// This is useful for NCHAR/VARCHAR fields that may have trailing spaces
type TrimAndCastTransformer struct{}

func (t *TrimAndCastTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	// Convert to string and trim whitespace
	result := toString(values[0])

	// Return nil for empty strings after trimming
	if result == "" {
		return nil, nil
	}

	return result, nil
}

// DateToTimestamptzTransformer converts a date to timestamptz
// Assumes date is at midnight UTC if no time component is provided
type DateToTimestamptzTransformer struct{}

func (t *DateToTimestamptzTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	timeVal, err := toTime(values[0])
	if err != nil {
		return nil, err
	}

	// Ensure it's in UTC
	return timeVal.UTC(), nil
}

// CastToTimestamptzTransformer converts a timestamp to timestamptz
type CastToTimestamptzTransformer struct{}

func (t *CastToTimestamptzTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	timeVal, err := toTime(values[0])
	if err != nil {
		return nil, err
	}

	// Ensure it's in UTC
	return timeVal.UTC(), nil
}

// CastToVarcharTransformer converts various types to varchar/text string format
// Handles: ibdouble, float8, int, nvarchar types
type CastToVarcharTransformer struct{}

func (t *CastToVarcharTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	value := values[0]

	// Handle different source types
	switch v := value.(type) {
	case float64, float32:
		// For floating point numbers, format as string
		return fmt.Sprintf("%v", v), nil
	case int, int8, int16, int32, int64:
		// For integers, format as string
		return fmt.Sprintf("%d", v), nil
	case uint, uint8, uint16, uint32, uint64:
		// For unsigned integers, format as string
		return fmt.Sprintf("%d", v), nil
	case string:
		// For strings (including nvarchar), trim whitespace
		result := toString(v)
		if result == "" {
			return nil, nil
		}
		return result, nil
	case []byte:
		// Handle byte arrays
		return string(v), nil
	default:
		// Fallback for any other type
		return fmt.Sprintf("%v", v), nil
	}
}

// CastToBytesTransformer converts various types to bytea format
// Handles: long raw, raw, var binary, and other binary types
type CastToBytesTransformer struct{}

func (t *CastToBytesTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	value := values[0]

	switch v := value.(type) {
	case []byte:
		// Already bytes, return as-is
		return v, nil
	case string:
		// Try to interpret as hex string (common for long raw/raw types)
		bytes, err := hex.DecodeString(v)
		if err == nil {
			return bytes, nil
		}
		// If not hex, convert string directly to bytes
		return []byte(v), nil
	case int, int8, int16, int32, int64:
		// Convert numeric types to byte representation
		return []byte(fmt.Sprintf("%v", v)), nil
	case float32, float64:
		// Convert float types to byte representation
		return []byte(fmt.Sprintf("%v", v)), nil
	default:
		// Fallback: attempt string conversion then to bytes
		return []byte(fmt.Sprintf("%v", v)), nil
	}
}

// CastToHexStringTransformer converts binary data to hex-encoded string
// Useful for storing bytea as hex strings in certain contexts
type CastToHexStringTransformer struct{}

func (t *CastToHexStringTransformer) Apply(values []interface{}) (interface{}, error) {
	if len(values) == 0 || values[0] == nil {
		return nil, nil
	}

	var data []byte

	switch v := values[0].(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		data = []byte(fmt.Sprintf("%v", v))
	}

	return hex.EncodeToString(data), nil
}
