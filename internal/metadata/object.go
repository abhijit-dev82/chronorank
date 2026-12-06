// Package metadata owns the immutable representation shared by ranking engines.
package metadata

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"
)

// ErrConflict indicates that observations of a retained rank key disagree.
var ErrConflict = errors.New("chronorank: conflicting metadata for retained key")

// Object holds an immutable JSON object. Its zero value means no metadata.
// Copies share immutable storage and can be compared with ==.
type Object struct {
	encoded string
}

// Parse takes ownership of no caller memory. It normalizes whitespace and
// object member order and preserves the original spelling of JSON numbers.
// An empty input denotes absence. An explicit value must be an object.
func Parse(data []byte) (Object, error) {
	if len(data) == 0 {
		return Object{}, nil
	}
	if !utf8.Valid(data) || !json.Valid(data) {
		return Object{}, errors.New("chronorank: metadata must contain valid UTF-8 JSON")
	}
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil || fields == nil {
		return Object{}, errors.New("chronorank: metadata must be a JSON object")
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return Object{}, err
	}
	return Object{encoded: string(encoded)}, nil
}

// Bytes returns caller-owned JSON bytes, or nil when metadata is absent.
func (o Object) Bytes() []byte {
	if o.encoded == "" {
		return nil
	}
	return []byte(o.encoded)
}

// MarshalJSON encodes the object, or null for the zero value.
func (o Object) MarshalJSON() ([]byte, error) {
	if o.encoded == "" {
		return []byte("null"), nil
	}
	return o.Bytes(), nil
}

// UnmarshalJSON reads an object. JSON null represents absence.
func (o *Object) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		*o = Object{}
		return nil
	}
	next, err := Parse(data)
	if err == nil {
		*o = next
	}
	return err
}
