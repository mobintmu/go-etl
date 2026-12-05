package utils

import (
	"encoding/binary"
	"fmt"
	"sort"
	"time"

	"github.com/cespare/xxhash/v2"
)

func HashFieldValue(h *xxhash.Digest, val interface{}) error {
	if val == nil {
		return writeNil(h)
	}

	switch v := val.(type) {
	case int:
		return writeInt(h, int64(v))
	case int8:
		return writeInt(h, int64(v))
	case int16:
		return writeInt(h, int64(v))
	case int32:
		return writeInt(h, int64(v))
	case int64:
		return writeInt(h, v)
	case uint:
		return writeUint(h, uint64(v))
	case uint8:
		return writeUint(h, uint64(v))
	case uint16:
		return writeUint(h, uint64(v))
	case uint32:
		return writeUint(h, uint64(v))
	case uint64:
		return writeUint(h, v)
	case float32:
		return writeFloat(h, float64(v))
	case float64:
		return writeFloat(h, v)
	case string:
		return writeString(h, v)
	case []byte:
		return writeBytes(h, v)
	case bool:
		return writeBool(h, v)
	case time.Time:
		return writeTime(h, v)
	case time.Duration:
		return writeDuration(h, v)
	case complex64:
		c128 := complex128(v)
		return writeComplex(h, real(c128), imag(c128))
	case complex128:
		return writeComplex(h, real(v), imag(v))
	case []string:
		return writeStringSlice(h, v)
	case []int64:
		return writeInt64Slice(h, v)
	case []uint64:
		return writeUint64Slice(h, v)
	case []float64:
		return writeFloat64Slice(h, v)
	case map[string]interface{}:
		return writeMap(h, v)
	default:
		// Fallback for unknown types
		return writeFallback(h, v)
	}
}

//
// --- Helper functions ---
//

func writeNil(h *xxhash.Digest) error {
	h.Write([]byte{0})
	return nil
}

func writeMarker(h *xxhash.Digest, marker byte) {
	h.Write([]byte{marker})
}

func writeInt(h *xxhash.Digest, v int64) error {
	writeMarker(h, 1)
	return binary.Write(h, binary.LittleEndian, v)
}

func writeUint(h *xxhash.Digest, v uint64) error {
	writeMarker(h, 2)
	return binary.Write(h, binary.LittleEndian, v)
}

func writeFloat(h *xxhash.Digest, v float64) error {
	writeMarker(h, 3)
	return binary.Write(h, binary.LittleEndian, v)
}

func writeString(h *xxhash.Digest, v string) error {
	writeMarker(h, 4)
	h.Write([]byte(v))
	return nil
}

func writeBytes(h *xxhash.Digest, v []byte) error {
	writeMarker(h, 5)
	h.Write(v)
	return nil
}

func writeBool(h *xxhash.Digest, v bool) error {
	writeMarker(h, 6)
	if v {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	return nil
}

func writeTime(h *xxhash.Digest, t time.Time) error {
	writeMarker(h, 7)
	return binary.Write(h, binary.LittleEndian, t.UnixNano())
}

func writeDuration(h *xxhash.Digest, d time.Duration) error {
	writeMarker(h, 8)
	return binary.Write(h, binary.LittleEndian, int64(d))
}

func writeComplex(h *xxhash.Digest, real, imag float64) error {
	writeMarker(h, 9)
	binary.Write(h, binary.LittleEndian, real)
	binary.Write(h, binary.LittleEndian, imag)
	return nil
}

func writeStringSlice(h *xxhash.Digest, v []string) error {
	writeMarker(h, 10)
	binary.Write(h, binary.LittleEndian, uint64(len(v)))
	for _, item := range v {
		HashFieldValue(h, item)
	}
	return nil
}

func writeInt64Slice(h *xxhash.Digest, v []int64) error {
	writeMarker(h, 10)
	binary.Write(h, binary.LittleEndian, uint64(len(v)))
	for _, item := range v {
		HashFieldValue(h, item)
	}
	return nil
}

func writeUint64Slice(h *xxhash.Digest, v []uint64) error {
	writeMarker(h, 10)
	binary.Write(h, binary.LittleEndian, uint64(len(v)))
	for _, item := range v {
		HashFieldValue(h, item)
	}
	return nil
}

func writeFloat64Slice(h *xxhash.Digest, v []float64) error {
	writeMarker(h, 10)
	binary.Write(h, binary.LittleEndian, uint64(len(v)))
	for _, item := range v {
		HashFieldValue(h, item)
	}
	return nil
}

func writeMap(h *xxhash.Digest, v map[string]interface{}) error {
	writeMarker(h, 11)
	binary.Write(h, binary.LittleEndian, uint64(len(v)))
	keys := make([]string, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		HashFieldValue(h, k)
		HashFieldValue(h, v[k])
	}
	return nil
}

func writeFallback(h *xxhash.Digest, v interface{}) error {
	writeMarker(h, 254)
	h.Write([]byte(fmt.Sprintf("%v", v)))
	return nil
}
