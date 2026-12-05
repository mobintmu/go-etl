package transformer

import (
	"fmt"
)

// Transformer defines the interface for transformation operations
type Transformer interface {
	Apply(values []interface{}) (interface{}, error)
}

// TransformerFactory creates transformers based on transformer name
type TransformerFactory struct {
	transformers map[string]Transformer
}

// NewTransformerFactory creates a new transformer factory with default transformers
func NewTransformerFactory() *TransformerFactory {
	return &TransformerFactory{
		transformers: map[string]Transformer{
			"identity":                   &IdentityTransformer{},
			"concatenate_with_delimiter": &ConcatenateTransformer{Delimiter: ","},
			"aggregate_to_json":          &AggregateJSONTransformer{},
			"cast_to_double":             &CastDoubleTransformer{},
			"trim_and_cast":              &TrimAndCastTransformer{},
			"date_to_timestamptz":        &DateToTimestamptzTransformer{},
			"cast_to_timestamptz":        &CastToTimestamptzTransformer{},
			"cast_to_varchar":            &CastToVarcharTransformer{},
			"cast_to_bytes":              &CastToBytesTransformer{},
			"cast_to_hex_string":         &CastToHexStringTransformer{},
		},
	}
}

// Register registers a new transformer
func (f *TransformerFactory) Register(name string, transformer Transformer) {
	f.transformers[name] = transformer
}

// Create returns a transformer for the given name
func (f *TransformerFactory) Create(name string) (Transformer, error) {
	transformer, exists := f.transformers[name]
	if !exists {
		return nil, fmt.Errorf("unknown transformer: %s", name)
	}
	return transformer, nil
}

// Apply applies the specified transformer to source values
func (f *TransformerFactory) Apply(transformerName string, values []interface{}) (interface{}, error) {
	transformer, err := f.Create(transformerName)
	if err != nil {
		return nil, err
	}
	return transformer.Apply(values)
}
