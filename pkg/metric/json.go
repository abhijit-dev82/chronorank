// Package metric selects numeric score fields from incoming metric records.
// Configure a selector once and use it while converting records into ranking
// events. A selector can be shared by concurrent callers.
package metric

import (
	"encoding/json"
	"fmt"
	"strings"
)

// NewJSONInt64 selects a signed 64-bit integer from a JSON object by its
// dot-separated, case-sensitive field path, for example "traffic.packets".
// The value must be an unquoted integer literal in int64 range. Missing
// fields, nulls, fractional numbers and exponent notation return errors.
func NewJSONInt64(path string) (func([]byte) (int64, error), error) {
	return newJSONSelector[int64](path)
}

// NewJSONFloat64 selects a finite float64 from a JSON object using the same
// field path syntax as NewJSONInt64. It accepts integer, fractional and
// exponent notation, with the usual float64 rounding.
func NewJSONFloat64(path string) (func([]byte) (float64, error), error) {
	return newJSONSelector[float64](path)
}

func newJSONSelector[T int64 | float64](path string) (func([]byte) (T, error), error) {
	fields := strings.Split(path, ".")
	for _, field := range fields {
		if strings.TrimSpace(field) == "" {
			return nil, fmt.Errorf("metric: empty field name in score path %q", path)
		}
	}
	return func(record []byte) (T, error) {
		// Retain the original number bytes. Decoding into interface{} would
		// round large integer scores through float64 before ranking.
		var raw json.RawMessage = record
		for _, field := range fields {
			var object map[string]json.RawMessage
			if err := json.Unmarshal(raw, &object); err != nil {
				return 0, fmt.Errorf("metric: score %q: reading object for %q: %w", path, field, err)
			}
			value, ok := object[field]
			if !ok {
				return 0, fmt.Errorf("metric: score %q: missing field %q", path, field)
			}
			raw = value
		}
		// Unmarshal accepts null for a scalar and leaves it at zero. A missing
		// observation and an explicit zero have different ranking semantics.
		if string(raw) == "null" {
			return 0, fmt.Errorf("metric: score %q is null", path)
		}
		var score T
		if err := json.Unmarshal(raw, &score); err != nil {
			return 0, fmt.Errorf("metric: score %q: %w", path, err)
		}
		return score, nil
	}, nil
}
