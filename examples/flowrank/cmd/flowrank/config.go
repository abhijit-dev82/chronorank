package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"time"

	pbmetric "github.com/abhijit-dev82/chronorank/adapters/protobuf"
	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/metric"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func parsePeriods(list string) ([]time.Duration, error) {
	var periods []time.Duration
	for _, part := range strings.Split(list, ",") {
		width, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil || width <= 0 || width%time.Minute != 0 {
			return nil, fmt.Errorf("invalid period %q: use whole minutes such as 5m,15m,30m", part)
		}
		if len(periods) > 0 && width <= periods[len(periods)-1] {
			return nil, fmt.Errorf("periods must increase strictly; got %s after %s", width, periods[len(periods)-1])
		}
		periods = append(periods, width)
	}
	return periods, nil
}

type scoreProjection struct {
	format  string
	id      string
	extract func([]byte) (int64, error)
}

func (p scoreProjection) score(s sample) (int64, error) {
	if p.format != s.format {
		return 0, fmt.Errorf("stored metric format %q does not match configured %q", s.format, p.format)
	}
	n, err := p.extract(s.payload)
	if err != nil {
		return 0, fmt.Errorf("metric %s: %w", p.id, err)
	}
	if p.id == rankapi.LegacyMetricID && n < 0 {
		return 0, fmt.Errorf("negative estimated bytes: %d", n)
	}
	return n, nil
}

func newProjection(format, field, descriptorFile, messageName string) (scoreProjection, error) {
	switch format {
	case "json":
		if descriptorFile != "" || messageName != "" {
			return scoreProjection{}, fmt.Errorf("protobuf options require -metric-format protobuf")
		}
		get, err := metric.NewJSONInt64(field)
		return scoreProjection{format, "json:" + field, get}, err
	case "protobuf":
		if descriptorFile == "" || messageName == "" {
			return scoreProjection{}, fmt.Errorf("protobuf requires -proto-descriptor and -proto-message")
		}
		data, err := os.ReadFile(descriptorFile)
		if err != nil {
			return scoreProjection{}, err
		}
		var set descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(data, &set); err != nil {
			return scoreProjection{}, fmt.Errorf("invalid descriptor set: %w", err)
		}
		files, err := protodesc.NewFiles(&set)
		if err != nil {
			return scoreProjection{}, err
		}
		desc, err := files.FindDescriptorByName(protoreflect.FullName(messageName))
		if err != nil {
			return scoreProjection{}, fmt.Errorf("resolve protobuf message %q: %w", messageName, err)
		}
		message, ok := desc.(protoreflect.MessageDescriptor)
		if !ok {
			return scoreProjection{}, fmt.Errorf("%q is not a message", messageName)
		}
		get, err := pbmetric.NewInt64(message, field)
		if err != nil {
			return scoreProjection{}, err
		}
		decode := func(data []byte) (int64, error) {
			m := dynamicpb.NewMessage(message)
			if err := proto.Unmarshal(data, m); err != nil {
				return 0, err
			}
			return get(m)
		}
		// Include the descriptor set so workers using different wire definitions cannot merge.
		id := fmt.Sprintf("protobuf:%s:%s@%x", messageName, field, sha256.Sum256(data))
		return scoreProjection{format, id, decode}, nil
	default:
		return scoreProjection{}, fmt.Errorf("unknown metric format %q", format)
	}
}
