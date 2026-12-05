package metric_test

import (
	"math"
	"strings"
	"testing"

	"github.com/abhijit-dev82/chronorank/pkg/metric"
)

func TestJSONInt64(t *testing.T) {
	const path = "counts.bytes"
	selectScore, err := metric.NewJSONInt64(path)
	if err != nil {
		t.Fatal(err)
	}
	for text, want := range map[string]int64{
		`{"counts":{"bytes": 0 }}`:                        0,
		`{"counts":{"bytes":9007199254740993},"bytes":0}`: 9007199254740993,
		`{"counts":{"bytes":9223372036854775807}}`:        math.MaxInt64,
		`{"counts":{"bytes":-9223372036854775808}}`:       math.MinInt64,
	} {
		got, err := selectScore([]byte(text))
		if err != nil || got != want {
			t.Errorf("selectScore(%s) = %d, %v; want %d", text, got, err, want)
		}
	}
	for _, text := range []string{
		`{}`, `null`, `[]`, `{"bytes":2,"counts":{}}`, `{"counts":2}`,
		`{"counts":[{"bytes":0}]}`, `{"counts":{"Bytes":1}}`,
		`{"counts":{"bytes": null }}`, `{"counts":{"bytes":true}}`, `{"counts":{"bytes":"2"}}`,
		`{"counts":{"bytes":2.5}}`, `{"counts":{"bytes":1e2}}`,
		`{"counts":{"bytes":9223372036854775808}}`, `{"counts":{"bytes":-9223372036854775809}}`,
		`{"counts":{"bytes":0},"bad":}`, `{"counts":{"bytes":0}} {}`,
	} {
		if _, err := selectScore([]byte(text)); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("selectScore(%q) error = %v; want error naming %q", text, err, path)
		}
	}
}

func TestJSONFloat64(t *testing.T) {
	selectScore, err := metric.NewJSONFloat64("latency")
	if err != nil {
		t.Fatal(err)
	}
	for text, want := range map[string]float64{
		`{"latency":-3.25e2}`: -325,
		`{"latency":0}`:       0,
		`{"latency":0.125}`:   0.125,
	} {
		if got, err := selectScore([]byte(text)); err != nil || got != want {
			t.Errorf("selectScore(%s) = %v, %v; want %v", text, got, err, want)
		}
	}
	for _, text := range []string{`{"latency":1e1000}`, `{"latency":NaN}`, `{"latency":"Inf"}`, `{"latency":null}`} {
		if _, err := selectScore([]byte(text)); err == nil || !strings.Contains(err.Error(), "latency") {
			t.Errorf("selectScore(%s) error = %v; want error naming latency", text, err)
		}
	}
}

func TestInvalidJSONPath(t *testing.T) {
	for _, path := range []string{"", "   ", ".bytes", "a.", "a..b", "a. .b"} {
		if _, err := metric.NewJSONInt64(path); err == nil {
			t.Errorf("NewJSONInt64(%q) succeeded", path)
		}
	}
}
