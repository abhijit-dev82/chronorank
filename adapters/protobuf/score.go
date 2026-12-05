// Package protobuf selects numeric scores from decoded protobuf messages.
// Compile a selector once per schema and configured field path, then reuse it
// concurrently with independently owned, decoded messages.
package protobuf

import (
	"fmt"
	"math"
	"reflect"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

type fieldPath struct {
	name    string
	root    protoreflect.MessageDescriptor
	parents []protoreflect.FieldDescriptor
	leaf    protoreflect.FieldDescriptor
}

func resolve(root protoreflect.MessageDescriptor, name string) (fieldPath, error) {
	if root == nil {
		return fieldPath{}, fmt.Errorf("protobuf score %q: missing message descriptor", name)
	}
	path := fieldPath{name: name, root: root}
	message := root
	parts := strings.Split(name, ".")
	for i, part := range parts {
		field := message.Fields().ByName(protoreflect.Name(part))
		if field == nil {
			return fieldPath{}, fmt.Errorf("protobuf score %q: field %q is absent from %s", name, part, message.FullName())
		}
		if field.Cardinality() == protoreflect.Repeated {
			return fieldPath{}, fmt.Errorf("protobuf score %q: %s is a repeated or map field", name, field.FullName())
		}
		if i == len(parts)-1 {
			path.leaf = field
			break
		}
		message = field.Message()
		if message == nil {
			return fieldPath{}, fmt.Errorf("protobuf score %q: %s must be a message", name, field.FullName())
		}
		path.parents = append(path.parents, field)
	}
	return path, nil
}

func (p fieldPath) value(message protoreflect.Message) (protoreflect.Value, error) {
	// A typed nil *dynamicpb.Message satisfies the interface but panics on IsValid.
	v := reflect.ValueOf(message)
	if message == nil || (v.Kind() == reflect.Pointer && v.IsNil()) || !message.IsValid() || message.Descriptor() != p.root {
		return protoreflect.Value{}, fmt.Errorf("protobuf score %q: expected a valid %s with the configured descriptor", p.name, p.root.FullName())
	}
	for _, field := range p.parents {
		if !message.Has(field) {
			return protoreflect.Value{}, fmt.Errorf("protobuf score %q: missing %s", p.name, field.FullName())
		}
		message = message.Get(field).Message()
	}
	if p.leaf.HasPresence() && !message.Has(p.leaf) {
		return protoreflect.Value{}, fmt.Errorf("protobuf score %q: missing %s", p.name, p.leaf.FullName())
	}
	return message.Get(p.leaf), nil
}

func isSigned(kind protoreflect.Kind) bool {
	switch kind {
	case protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind, protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
		return true
	}
	return false
}

func isUnsigned(kind protoreflect.Kind) bool {
	switch kind {
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind, protoreflect.Fixed32Kind, protoreflect.Fixed64Kind:
		return true
	}
	return false
}

// NewInt64 resolves a dot-separated path of proto source field names ending
// at a singular signed or unsigned integer. Extraction rejects unsigned values
// larger than MaxInt64 and missing explicitly present fields. A proto3 scalar
// with implicit presence yields its wire default of zero when omitted.
func NewInt64(desc protoreflect.MessageDescriptor, path string) (func(protoreflect.Message) (int64, error), error) {
	p, err := resolve(desc, path)
	if err != nil {
		return nil, err
	}
	signed := isSigned(p.leaf.Kind())
	if !signed && !isUnsigned(p.leaf.Kind()) {
		return nil, fmt.Errorf("protobuf score %q: int64 ranking requires an integer field, got %s", path, p.leaf.Kind())
	}
	return func(message protoreflect.Message) (int64, error) {
		value, err := p.value(message)
		if err != nil {
			return 0, err
		}
		if signed {
			return value.Int(), nil
		}
		n := value.Uint()
		if n > math.MaxInt64 {
			return 0, fmt.Errorf("protobuf score %q: %d exceeds int64", path, n)
		}
		return int64(n), nil
	}, nil
}

// NewFloat64 resolves a numeric field. Extraction rejects NaN, infinity and
// integers that would lose precision in float64. Field presence follows the
// same rules as NewInt64.
func NewFloat64(desc protoreflect.MessageDescriptor, path string) (func(protoreflect.Message) (float64, error), error) {
	p, err := resolve(desc, path)
	if err != nil {
		return nil, err
	}
	kind := p.leaf.Kind()
	signed, unsigned := isSigned(kind), isUnsigned(kind)
	if !signed && !unsigned && kind != protoreflect.FloatKind && kind != protoreflect.DoubleKind {
		return nil, fmt.Errorf("protobuf score %q: float64 ranking requires a numeric field, got %s", path, kind)
	}
	return func(message protoreflect.Message) (float64, error) {
		value, err := p.value(message)
		if err != nil {
			return 0, err
		}
		switch {
		case signed:
			n := value.Int()
			f := float64(n)
			if f >= 1<<63 || int64(f) != n {
				return 0, fmt.Errorf("protobuf score %q: %d loses precision in float64", path, n)
			}
			return f, nil
		case unsigned:
			n := value.Uint()
			f := float64(n)
			if f >= 1<<64 || uint64(f) != n {
				return 0, fmt.Errorf("protobuf score %q: %d loses precision in float64", path, n)
			}
			return f, nil
		default:
			f := value.Float()
			if math.IsInf(f, 0) || math.IsNaN(f) {
				return 0, fmt.Errorf("protobuf score %q: expected a finite value", path)
			}
			return f, nil
		}
	}, nil
}
