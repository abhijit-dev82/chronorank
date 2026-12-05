package protobuf_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/abhijit-dev82/chronorank/adapters/protobuf"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"google.golang.org/protobuf/types/pluginpb"
)

func ExampleNewInt64() {
	// This application's producer publishes google.protobuf.Duration records.
	// Seconds is chosen at startup. Each record is ordinary protobuf wire data.
	var duration durationpb.Duration
	selectScore, err := protobuf.NewInt64(duration.ProtoReflect().Descriptor(), "seconds")
	if err != nil {
		panic(err)
	}
	if err := proto.Unmarshal([]byte{0x08, 0x2a}, &duration); err != nil {
		panic(err)
	}
	score, err := selectScore(duration.ProtoReflect())
	fmt.Println(score, err)
	// Output: 42 <nil>
}

func TestNestedWireFields(t *testing.T) {
	record := &pluginpb.CodeGeneratorRequest{CompilerVersion: &pluginpb.Version{Major: proto.Int32(42), Minor: proto.Int32(7)}}
	desc := record.ProtoReflect().Descriptor()
	wire, err := proto.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	decoded := dynamicpb.NewMessage(desc)
	if err := proto.Unmarshal(wire, decoded); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int64{"compiler_version.major": 42, "compiler_version.minor": 7} {
		selectScore, err := protobuf.NewInt64(desc, path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := selectScore(decoded)
		if err != nil || got != want {
			t.Fatalf("%s = %d, %v; want %d", path, got, err, want)
		}
	}
}

func TestInvalidPathsAndTypes(t *testing.T) {
	desc := (&pluginpb.CodeGeneratorRequest{}).ProtoReflect().Descriptor()
	for _, path := range []string{"", "compilerVersion.major", "compiler_version..major", "unknown", "compiler_version", "compiler_version.major.value", "file_to_generate", "proto_file.options", "compiler_version.suffix"} {
		if _, err := protobuf.NewInt64(desc, path); err == nil {
			t.Errorf("accepted path %q", path)
		}
	}
	if _, err := protobuf.NewInt64(nil, "bytes"); err == nil {
		t.Error("accepted nil descriptor")
	}
	if _, err := protobuf.NewFloat64((&structpb.Struct{}).ProtoReflect().Descriptor(), "fields"); err == nil {
		t.Error("accepted map field")
	}
	if _, err := protobuf.NewFloat64(desc, "parameter"); err == nil {
		t.Error("accepted string field")
	}
	if _, err := protobuf.NewInt64((&wrapperspb.DoubleValue{}).ProtoReflect().Descriptor(), "value"); err == nil {
		t.Error("accepted floating field for integer score")
	}
}

func TestPresenceAndDescriptorIdentity(t *testing.T) {
	record := &pluginpb.CodeGeneratorRequest{}
	desc := record.ProtoReflect().Descriptor()
	read, err := protobuf.NewInt64(desc, "compiler_version.major")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := read(record.ProtoReflect()); err == nil {
		t.Fatal("accepted absent containing message")
	}
	record.CompilerVersion = &pluginpb.Version{}
	if _, err := read(record.ProtoReflect()); err == nil {
		t.Fatal("accepted absent optional field")
	}
	record.CompilerVersion.Major = proto.Int32(0)
	if n, err := read(record.ProtoReflect()); n != 0 || err != nil {
		t.Fatalf("explicit zero = %d, %v", n, err)
	}
	oneof := structpb.NewStringValue("no numeric reading")
	readNumber, err := protobuf.NewFloat64(oneof.ProtoReflect().Descriptor(), "number_value")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readNumber(oneof.ProtoReflect()); err == nil {
		t.Error("accepted an inactive oneof alternative")
	}
	if n, err := readNumber(structpb.NewNumberValue(0).ProtoReflect()); n != 0 || err != nil {
		t.Errorf("active oneof zero = %v, %v", n, err)
	}
	intDesc := (&wrapperspb.Int64Value{}).ProtoReflect().Descriptor()
	read, err = protobuf.NewInt64(intDesc, "value")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := read(dynamicpb.NewMessage(intDesc)); n != 0 || err != nil {
		t.Fatalf("implicit proto3 zero = %d, %v", n, err)
	}
	copy, err := protodesc.NewFile(protodesc.ToFileDescriptorProto(intDesc.ParentFile()), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []protoreflect.Message{nil, (*dynamicpb.Message)(nil), (*wrapperspb.Int64Value)(nil).ProtoReflect(), record.ProtoReflect(), dynamicpb.NewMessage(copy.Messages().ByName(intDesc.Name()))} {
		if _, err := read(wrong); err == nil {
			t.Error("accepted nil message or mismatched descriptor")
		}
	}
}

func TestNumericLimits(t *testing.T) {
	selectInt, err := protobuf.NewInt64((&wrapperspb.UInt64Value{}).ProtoReflect().Descriptor(), "value")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := selectInt(wrapperspb.UInt64(math.MaxInt64).ProtoReflect()); err != nil || got != math.MaxInt64 {
		t.Fatalf("max int64 = %d, %v", got, err)
	}
	if _, err := selectInt(wrapperspb.UInt64(1 << 63).ProtoReflect()); err == nil {
		t.Error("accepted overflow")
	}
	for _, test := range []struct {
		record proto.Message
		want   float64
		fail   bool
	}{
		{wrapperspb.Int64(math.MinInt64), math.MinInt64, false},
		{wrapperspb.UInt64(1 << 63), 1 << 63, false},
		{wrapperspb.UInt32(8), 8, false},
		{wrapperspb.Int64(math.MaxInt64), 0, true},
		{wrapperspb.UInt64(math.MaxUint64), 0, true},
		{wrapperspb.Int64(-(1<<53 + 1)), 0, true},
		{wrapperspb.UInt64(1<<53 + 1), 0, true},
		{wrapperspb.Float(1.5), 1.5, false},
		{wrapperspb.Double(-1.25), -1.25, false},
		{wrapperspb.Double(math.Inf(-1)), 0, true},
		{wrapperspb.Float(float32(math.NaN())), 0, true},
	} {
		read, err := protobuf.NewFloat64(test.record.ProtoReflect().Descriptor(), "value")
		if err != nil {
			t.Fatal(err)
		}
		got, err := read(test.record.ProtoReflect())
		if got != test.want || (err != nil) != test.fail {
			t.Errorf("reading %v = %v, %v", test.record, got, err)
		}
	}
}
