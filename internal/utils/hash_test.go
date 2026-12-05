package utils

import (
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
)

func TestHashFieldValue_NilValue(t *testing.T) {
	h := xxhash.New()
	err := HashFieldValue(h, nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	hash1 := h.Sum64()

	// Verify nil produces consistent hash
	h2 := xxhash.New()
	HashFieldValue(h2, nil)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("nil values should produce consistent hashes: %d != %d", hash1, hash2)
	}
}

func TestHashFieldValue_IntTypes(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
	}{
		{"int", int(42)},
		{"int8", int8(42)},
		{"int16", int16(42)},
		{"int32", int32(42)},
		{"int64", int64(42)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := xxhash.New()
			err := HashFieldValue(h, tt.value)
			if err != nil {
				t.Errorf("expected no error, got %v", err)
			}
			hash1 := h.Sum64()

			// Verify same value produces same hash
			h2 := xxhash.New()
			HashFieldValue(h2, tt.value)
			hash2 := h2.Sum64()

			if hash1 != hash2 {
				t.Errorf("%s: hashes should be consistent", tt.name)
			}
		})
	}
}

func TestHashFieldValue_UintTypes(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
	}{
		{"uint", uint(42)},
		{"uint8", uint8(42)},
		{"uint16", uint16(42)},
		{"uint32", uint32(42)},
		{"uint64", uint64(42)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := xxhash.New()
			err := HashFieldValue(h, tt.value)
			if err != nil {
				t.Errorf("expected no error, got %v", err)
			}
			hash1 := h.Sum64()

			h2 := xxhash.New()
			HashFieldValue(h2, tt.value)
			hash2 := h2.Sum64()

			if hash1 != hash2 {
				t.Errorf("%s: hashes should be consistent", tt.name)
			}
		})
	}
}

func TestHashFieldValue_FloatTypes(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
	}{
		{"float32", float32(3.14)},
		{"float64", float64(3.14159)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := xxhash.New()
			err := HashFieldValue(h, tt.value)
			if err != nil {
				t.Errorf("expected no error, got %v", err)
			}
			hash1 := h.Sum64()

			h2 := xxhash.New()
			HashFieldValue(h2, tt.value)
			hash2 := h2.Sum64()

			if hash1 != hash2 {
				t.Errorf("%s: hashes should be consistent", tt.name)
			}
		})
	}
}

func TestHashFieldValue_StringAndBytes(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
	}{
		{"string", "hello world"},
		{"empty string", ""},
		{"bytes", []byte("hello")},
		{"empty bytes", []byte("")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := xxhash.New()
			err := HashFieldValue(h, tt.value)
			if err != nil {
				t.Errorf("expected no error, got %v", err)
			}
			hash1 := h.Sum64()

			h2 := xxhash.New()
			HashFieldValue(h2, tt.value)
			hash2 := h2.Sum64()

			if hash1 != hash2 {
				t.Errorf("%s: hashes should be consistent", tt.name)
			}
		})
	}
}

func TestHashFieldValue_Bool(t *testing.T) {
	h1 := xxhash.New()
	HashFieldValue(h1, true)
	trueHash := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, false)
	falseHash := h2.Sum64()

	if trueHash == falseHash {
		t.Errorf("true and false should produce different hashes")
	}

	// Verify consistency
	h3 := xxhash.New()
	HashFieldValue(h3, true)
	if h3.Sum64() != trueHash {
		t.Errorf("true should produce consistent hashes")
	}
}

func TestHashFieldValue_Time(t *testing.T) {
	now := time.Now()

	h1 := xxhash.New()
	err := HashFieldValue(h1, now)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, now)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same time should produce same hash")
	}

	// Different time should produce different hash
	laterTime := now.Add(time.Second)
	h3 := xxhash.New()
	HashFieldValue(h3, laterTime)
	hash3 := h3.Sum64()

	if hash1 == hash3 {
		t.Errorf("different times should produce different hashes")
	}
}

func TestHashFieldValue_Duration(t *testing.T) {
	dur := 5 * time.Second

	h1 := xxhash.New()
	err := HashFieldValue(h1, dur)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, dur)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same duration should produce same hash")
	}
}

func TestHashFieldValue_Complex(t *testing.T) {
	c1 := complex64(complex(1, 2))
	c2 := complex128(complex(1, 2))

	h1 := xxhash.New()
	HashFieldValue(h1, c1)
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, c2)
	hash2 := h2.Sum64()

	// Same complex value should produce same hash regardless of size
	if hash1 != hash2 {
		t.Errorf("complex64 and complex128 with same value should produce same hash")
	}

	// Different complex value should produce different hash
	h3 := xxhash.New()
	HashFieldValue(h3, complex(3, 4))
	hash3 := h3.Sum64()

	if hash1 == hash3 {
		t.Errorf("different complex values should produce different hashes")
	}
}

func TestHashFieldValue_StringSlice(t *testing.T) {
	slice := []string{"a", "b", "c"}

	h1 := xxhash.New()
	err := HashFieldValue(h1, slice)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, slice)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same string slice should produce same hash")
	}

	// Different order should produce different hash
	h3 := xxhash.New()
	HashFieldValue(h3, []string{"c", "b", "a"})
	hash3 := h3.Sum64()

	if hash1 == hash3 {
		t.Errorf("different string slice order should produce different hashes")
	}
}

func TestHashFieldValue_Int64Slice(t *testing.T) {
	slice := []int64{1, 2, 3}

	h1 := xxhash.New()
	err := HashFieldValue(h1, slice)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, slice)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same int64 slice should produce same hash")
	}
}

func TestHashFieldValue_Float64Slice(t *testing.T) {
	slice := []float64{1.5, 2.5, 3.5}

	h1 := xxhash.New()
	err := HashFieldValue(h1, slice)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	hash1 := h1.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, slice)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same float64 slice should produce same hash")
	}
}

func TestHashFieldValue_Map(t *testing.T) {
	// Maps should produce same hash regardless of insertion order
	m1 := map[string]interface{}{
		"name": "John",
		"age":  30,
	}

	h1 := xxhash.New()
	HashFieldValue(h1, m1)
	hash1 := h1.Sum64()

	m2 := map[string]interface{}{
		"age":  30,
		"name": "John",
	}

	h2 := xxhash.New()
	HashFieldValue(h2, m2)
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("maps with same content should produce same hash regardless of insertion order")
	}

	// Different content should produce different hash
	m3 := map[string]interface{}{
		"name": "Jane",
		"age":  25,
	}

	h3 := xxhash.New()
	HashFieldValue(h3, m3)
	hash3 := h3.Sum64()

	if hash1 == hash3 {
		t.Errorf("different maps should produce different hashes")
	}
}

func TestHashFieldValue_SequentialValues(t *testing.T) {
	// Test a sequence of different values
	values := []interface{}{
		int64(1),
		"hello",
		3.14,
		true,
		[]byte("world"),
	}

	h := xxhash.New()
	for _, v := range values {
		err := HashFieldValue(h, v)
		if err != nil {
			t.Errorf("expected no error for %v, got %v", v, err)
		}
	}

	hash1 := h.Sum64()

	// Same sequence should produce same hash
	h2 := xxhash.New()
	for _, v := range values {
		HashFieldValue(h2, v)
	}
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same sequence should produce same hash")
	}
}

func TestHashFieldValue_Fallback(t *testing.T) {
	// Test fallback for unsupported types
	type customType struct {
		value string
	}

	h := xxhash.New()
	err := HashFieldValue(h, customType{"test"})
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}

	hash1 := h.Sum64()

	h2 := xxhash.New()
	HashFieldValue(h2, customType{"test"})
	hash2 := h2.Sum64()

	if hash1 != hash2 {
		t.Errorf("same custom type should produce same hash")
	}
}

func BenchmarkHashFieldValue_Int64(b *testing.B) {
	h := xxhash.New()
	for i := 0; i < b.N; i++ {
		h.Reset()
		HashFieldValue(h, int64(42))
	}
}

func BenchmarkHashFieldValue_String(b *testing.B) {
	h := xxhash.New()
	s := "hello world this is a test string"
	for i := 0; i < b.N; i++ {
		h.Reset()
		HashFieldValue(h, s)
	}
}

func BenchmarkHashFieldValue_Map(b *testing.B) {
	h := xxhash.New()
	m := map[string]interface{}{
		"name":  "John",
		"age":   30,
		"email": "john@example.com",
	}
	for i := 0; i < b.N; i++ {
		h.Reset()
		HashFieldValue(h, m)
	}
}
