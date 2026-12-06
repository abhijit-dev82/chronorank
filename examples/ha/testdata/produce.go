// This fixture writes JSON observations to their actual managed partitions.
// Build it from the flowrank example module to use the same routing algorithm.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/segmentio/kafka-go"
)

func run() error {
	if len(os.Args) != 3 {
		return fmt.Errorf("usage: produce BROKER MANIFEST_JSON < observations.ndjson")
	}
	var manifest ownership.Manifest
	if err := json.Unmarshal([]byte(os.Args[2]), &manifest); err != nil {
		return err
	}
	if err := manifest.Validate(); err != nil {
		return err
	}
	writer := kafka.Writer{
		Addr: kafka.TCP(os.Args[1]), Topic: manifest.Topic, RequiredAcks: kafka.RequireAll,
		Balancer: kafka.BalancerFunc(func(m kafka.Message, _ ...int) int { return manifest.Partition(string(m.Key)) }),
	}
	defer writer.Close()
	var batch []kafka.Message
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		var row struct{ Flow string }
		if err := json.Unmarshal(input.Bytes(), &row); err != nil {
			return err
		}
		if row.Flow == "" {
			return fmt.Errorf("observation requires flow key")
		}
		batch = append(batch, kafka.Message{Key: []byte(row.Flow), Value: []byte(input.Text())})
	}
	if err := input.Err(); err != nil {
		return err
	}
	if len(batch) == 0 {
		return fmt.Errorf("expected fixture data on stdin")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return writer.WriteMessages(ctx, batch...)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
