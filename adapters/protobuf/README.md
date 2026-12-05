# Protobuf score fields

The optional `github.com/abhijit-dev82/chronorank/adapters/protobuf` module lets a service choose a score by its field name in the producer's protobuf schema. For example, the same Kafka topic can support one ranking by `counters.bytes` and another by `counters.packets`.

```proto
syntax = "proto3";
message Counters {
  optional uint64 bytes = 1;
  optional uint64 packets = 2;
}
message Observation {
  Counters counters = 1;
}
```

Install the adapter in the application that decodes the metrics.

```sh
go get github.com/abhijit-dev82/chronorank/adapters/protobuf
```

With this schema generated into your application's `metricspb` package, resolve the configured path once at startup. The following function takes a path such as `"counters.bytes"` and returns a decoder for binary Kafka values.

```go
// Imports: github.com/abhijit-dev82/chronorank/adapters/protobuf,
// google.golang.org/protobuf/proto and your generated metricspb package.
func scoreDecoder(field string) (func([]byte) (int64, error), error) {
    desc := (&metricspb.Observation{}).ProtoReflect().Descriptor()
    score, err := protobuf.NewInt64(desc, field)
    if err != nil {
        return nil, err
    }
    return func(wire []byte) (int64, error) {
        var observation metricspb.Observation
        if err := proto.Unmarshal(wire, &observation); err != nil {
            return 0, err
        }
        return score(observation.ProtoReflect())
    }, nil
}
```

Pass the resulting value as `chronorank.Event.Score` or `chronorank.WindowEvent.Score` alongside the event timestamp, key and optional group. A service already decoding messages can pass the same decoded instance directly to the selector. Schemas loaded at runtime can use `dynamicpb.NewMessage(desc)` with the same descriptor used to compile the selector. [Runnable wire-format example](score_test.go) · [Go protobuf reflection](https://pkg.go.dev/google.golang.org/protobuf/reflect/protoreflect)

| Selection | Behavior |
| --- | --- |
| Field path | Use dot-separated proto source names. Intermediate fields must be singular messages. Repeated fields and maps need an application-defined reduction. |
| Integer ranking | `NewInt64` accepts signed and unsigned protobuf integers. Values above the signed 64-bit maximum return an error. |
| Floating-point ranking | `NewFloat64` accepts finite float and double values and integers exactly representable by float64. |
| Presence | Missing containing messages, absent optional fields and inactive oneof alternatives return an error. With proto3 implicit scalar presence, protobuf represents both omission and explicit zero as zero. Declare the score `optional` if your producer needs to distinguish those cases. |
| Schema change | Build the selector with the descriptor for each schema version. A selector rejects a message created with another descriptor. |
