package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// A descriptor for ../../metric.proto, built here so the suite can run
// without protoc or pre-generated code. The wire fixtures below follow it.
func metricDescriptorFile(t *testing.T) string {
	t.Helper()
	field := func(name string, number int32, kind descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name: proto.String(name), Number: proto.Int32(number),
			Type: kind.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}
	}
	counters := field("counters", 1, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE)
	counters.TypeName = proto.String(".telemetry.Counters")
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{
		Name: proto.String("metric.proto"), Package: proto.String("telemetry"), Syntax: proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Metric"), Field: []*descriptorpb.FieldDescriptorProto{counters}},
			{Name: proto.String("Counters"), Field: []*descriptorpb.FieldDescriptorProto{
				field("bytes", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64),
				field("packets", 2, descriptorpb.FieldDescriptorProto_TYPE_UINT64),
			}},
		},
	}}}
	body, err := proto.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "metric.pb")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestProtobufKafkaScore(t *testing.T) {
	desc := metricDescriptorFile(t)
	headers := []kafka.Header{
		{Key: "at", Value: []byte("2026-01-02T12:03:04.123456789Z")},
		{Key: "tenant", Value: []byte("east")}, {Key: "flow", Value: []byte("f1")},
		{Key: "trace", Value: []byte("other metadata")},
	}
	// Metric{counters: {bytes: 80, packets: 7}}.
	wire := []byte{0x0a, 4, 0x08, 80, 0x10, 7}
	s, err := decodeSample("protobuf", kafka.Message{Headers: headers, Value: wire})
	if err != nil {
		t.Fatal(err)
	}
	if s.Tenant != "east" || s.Flow != "f1" || !s.At.Equal(time.Date(2026, 1, 2, 12, 3, 4, 123456789, time.UTC)) || !bytes.Equal(s.payload, wire) {
		t.Fatalf("decoded sample = %+v", s)
	}
	for path, want := range map[string]int64{"counters.bytes": 80, "counters.packets": 7} {
		projection, err := newProjection("protobuf", path, desc, "telemetry.Metric")
		if err != nil {
			t.Fatal(err)
		}
		if got, err := projection.score(s); err != nil || got != want {
			t.Fatalf("score(%s) = %d, %v", path, got, err)
		}
	}
	packets, err := newProjection("protobuf", "counters.packets", desc, "telemetry.Metric")
	if err != nil {
		t.Fatal(err)
	}
	s.payload = []byte{0x0a, 2, 0x10, 0}
	if got, err := packets.score(s); err != nil || got != 0 {
		t.Errorf("explicit zero = %d, %v", got, err)
	}
	for _, raw := range [][]byte{{0x0a, 2, 0x08, 80}, {}, {0x80}} {
		s.payload = raw
		if _, err := packets.score(s); err == nil {
			t.Errorf("accepted missing score or malformed wire %x", raw)
		}
	}
	s.format, s.payload = "json", wire
	if _, err := packets.score(s); err == nil {
		t.Error("accepted archived row with a different wire format")
	}
	for i := 0; i < 3; i++ {
		missing := append(slices.Clone(headers[:i]), headers[i+1:]...)
		duplicate := append(slices.Clone(headers), headers[i])
		for _, invalid := range [][]kafka.Header{missing, duplicate} {
			if _, err := decodeSample("protobuf", kafka.Message{Headers: invalid, Value: wire}); err == nil {
				t.Errorf("accepted bad %s headers: %+v", headers[i].Key, invalid)
			}
		}
	}
	headers[0].Value = []byte("1234")
	if _, err := decodeSample("protobuf", kafka.Message{Headers: headers, Value: wire}); err == nil {
		t.Error("accepted non-RFC3339 event time")
	}
}

func TestJSONKafkaScore(t *testing.T) {
	projection, err := newProjection("json", "counters.delta", "", "")
	if err != nil {
		t.Fatal(err)
	}
	s, err := decodeSample("json", kafka.Message{Value: []byte(`{"at":"2026-01-02T12:03:04Z","tenant":"east","flow":"f1","counters":{"delta":-7}}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := projection.score(s); err != nil || got != -7 {
		t.Fatalf("nested signed score = %d, %v", got, err)
	}
	s.payload = []byte(`{"counters":{}}`)
	if _, err := projection.score(s); err == nil {
		t.Error("accepted missing nested score")
	}
	defaultBytes, err := newProjection("json", "bytes", "", "")
	if err != nil {
		t.Fatal(err)
	}
	s.payload = []byte(`{"bytes":-2}`)
	if _, err := defaultBytes.score(s); err == nil {
		t.Error("accepted negative legacy byte count")
	}
}

func TestMetricEventTimeUTC(t *testing.T) {
	end := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	var events []chronorank.WindowEvent[int64]
	for _, format := range []string{"json", "protobuf"} {
		decode := func(at string) (sample, error) {
			if format == "json" {
				return decodeSample(format, kafka.Message{Value: []byte(`{"at":"` + at + `","tenant":"t","flow":"f","bytes":1}`)})
			}
			return decodeSample(format, kafka.Message{Value: []byte{0x08, 1}, Headers: []kafka.Header{
				{Key: "at", Value: []byte(at)}, {Key: "tenant", Value: []byte("t")}, {Key: "flow", Value: []byte("f")},
			}})
		}
		for _, at := range []string{
			"2026-03-31T23:59:59.999999999Z", "2026-03-31T19:59:59.999999999-04:00", "2026-04-01T05:29:59.999999999+05:30",
		} {
			s, err := decode(at)
			if err != nil || s.At != end.Add(-time.Nanosecond) {
				t.Fatalf("%s at %q decoded as %v (%v), err=%v", format, at, s.At, s.At.Location(), err)
			}
			events = append(events, chronorank.WindowEvent[int64]{At: s.At, Group: s.Tenant, Key: s.Flow, Score: 1})
		}
		if _, err := decode("2026-04-01T05:29:59"); err == nil {
			t.Errorf("%s accepted a timestamp without a UTC offset", format)
		}
	}
	// A publisher in another region uses the same exclusive end instant.
	regionalEnd := end.In(time.FixedZone("UTC+09", 9*60*60))
	events = append(events, chronorank.WindowEvent[int64]{At: regionalEnd, Group: "t", Key: "f", Score: 100})
	for _, engine := range []string{"minute", "rings"} {
		r := testRanker(t, engine, nil, func() time.Time { return regionalEnd })
		if _, err := r.WriteBatch(events); err != nil {
			t.Fatal(err)
		}
		if err := r.Publish(regionalEnd); err != nil {
			t.Fatal(err)
		}
		view := r.View()
		if view.AsOf() != end {
			t.Fatalf("%s publication = %v (%v), want %v", engine, view.AsOf(), view.AsOf().Location(), end)
		}
		for _, width := range []time.Duration{5 * time.Minute, 15 * time.Minute} {
			board, err := view.Top("t", width)
			if err != nil || board.Len() != 1 || board.At(0).Score != 6 {
				t.Fatalf("%s %v board = %v, err=%v", engine, width, board.Entries(), err)
			}
		}
	}
}

func TestProjectionSetupErrors(t *testing.T) {
	desc := metricDescriptorFile(t)
	malformed := filepath.Join(t.TempDir(), "invalid.pb")
	if err := os.WriteFile(malformed, []byte{0xff}, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ format, field, descriptor, message string }{
		{"csv", "bytes", "", ""},
		{"json", "bytes", desc, ""},
		{"protobuf", "counters.bytes", "", "telemetry.Metric"},
		{"protobuf", "counters.bytes", desc, ""},
		{"protobuf", "counters.bytes", malformed, "telemetry.Metric"},
		{"protobuf", "counters.bytes", desc, "telemetry.Unknown"},
		{"protobuf", "counters.bytes", desc, "telemetry.Metric.counters"},
		{"protobuf", "counters.missing", desc, "telemetry.Metric"},
	} {
		if _, err := newProjection(tc.format, tc.field, tc.descriptor, tc.message); err == nil {
			t.Errorf("accepted invalid projection %+v", tc)
		}
	}
}

func TestParseServicePeriods(t *testing.T) {
	got, err := parsePeriods("5m, 15m,30m")
	want := []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("periods = %v, %v", got, err)
	}
	for _, list := range []string{"", "5m,", "10s", "-5m", "30m,5m", "5m,5m", "0m", "abc"} {
		if _, err := parsePeriods(list); err == nil {
			t.Errorf("accepted invalid periods %q", list)
		}
	}
}

func TestTombstoneIsDistinctFromEmptyProtobufMessage(t *testing.T) {
	headers := []kafka.Header{{Key: "at", Value: []byte("2026-12-05T10:02:00Z")}, {Key: "tenant", Value: []byte("blue")}, {Key: "flow", Value: []byte("a")}}
	if _, err := decodeSample("protobuf", kafka.Message{Headers: headers}); err == nil {
		t.Fatal("accepted a tombstone")
	}
	if _, err := decodeSample("protobuf", kafka.Message{Headers: headers, Value: []byte{}}); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataFromJSONAndProtobufHeaders(t *testing.T) {
	const fields = `{"rack":"r3","port":9007199254740993}`
	want, err := chronorank.ParseMetadata([]byte(fields))
	if err != nil {
		t.Fatal(err)
	}
	headers := []kafka.Header{
		{Key: "at", Value: []byte("2026-01-01T00:00:00Z")},
		{Key: "tenant", Value: []byte("blue")}, {Key: "flow", Value: []byte("a")},
		{Key: "metadata", Value: []byte(fields)},
	}
	for format, msg := range map[string]kafka.Message{
		"json":     {Value: []byte(`{"at":"2026-01-01T00:00:00Z","tenant":"blue","flow":"a","metadata":` + fields + `}`)},
		"protobuf": {Value: []byte{}, Headers: headers},
	} {
		s, err := decodeSample(format, msg)
		if err != nil || s.Metadata != want {
			t.Errorf("%s metadata = %s, %v", format, s.Metadata.Bytes(), err)
		}
	}
	bad := append(slices.Clone(headers), headers[3])
	if _, err := decodeSample("protobuf", kafka.Message{Value: []byte{}, Headers: bad}); err == nil {
		t.Error("accepted duplicate metadata header")
	}
	for _, data := range []string{"", "null", "[]", "bad"} {
		headers[3].Value = []byte(data)
		if _, err := decodeSample("protobuf", kafka.Message{Value: []byte{}, Headers: headers}); err == nil {
			t.Errorf("accepted invalid metadata header %q", data)
		}
	}
}
