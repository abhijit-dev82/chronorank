// Package ownership maps ranking identities onto logical shards in a versioned
// scope. All replicas use the same complete Kafka partition map for an epoch.
package ownership

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
)

// Manifest assigns every physical partition of a scope's topic to exactly
// one logical shard. Treat the owners slice as immutable after validation.
type Manifest struct {
	Scope  string   `json:"scope"`
	Epoch  int64    `json:"epoch"`
	Topic  string   `json:"topic"`
	Owners []string `json:"owners"`
}

func (m Manifest) Validate() error {
	if !workerv1.ValidIdentity(m.Scope) || m.Epoch <= 0 || !workerv1.ValidIdentity(m.Topic) || len(m.Owners) == 0 {
		return errors.New("ownership requires a scope, positive epoch, topic and nonempty owners")
	}
	for p, shard := range m.Owners {
		if !workerv1.ValidIdentity(shard) {
			return fmt.Errorf("invalid owner for partition %d", p)
		}
	}
	return nil
}

func (m Manifest) Equal(other Manifest) bool {
	return m.Scope == other.Scope && m.Epoch == other.Epoch && m.Topic == other.Topic && slices.Equal(m.Owners, other.Owners)
}

// Partition selects a stable physical Kafka partition. Producers must use
// this algorithm on the normalized UTF-8 ranking key before choosing a partition.
// It requires a validated manifest. Epochs keep the same partition count.
func (m Manifest) Partition(key string) int {
	hash := sha256.Sum256([]byte(key))
	return int(binary.BigEndian.Uint64(hash[:8]) % uint64(len(m.Owners)))
}

// Owner co-locates all groups for a key. This also gives the optional
// all-groups rollup a single owner, including for keys shared by tenants.
func (m Manifest) Owner(group, key string) string { return m.Owners[m.Partition(key)] }

// Admit checks the source before deciding whether a replica should accumulate
// the event. Even a nonowner must surface a misplaced event as an error.
func (m Manifest) Admit(topic, shard, group, key string, partition int) (bool, error) {
	if topic != m.Topic || key == "" {
		return false, errors.New("unexpected ownership topic or empty ranking key")
	}
	want := m.Partition(key)
	if partition != want {
		return false, fmt.Errorf("misrouted ranking key %q: expected Kafka partition %d, got %d", key, want, partition)
	}
	return m.Owners[want] == shard, nil
}

// Cut contains the exclusive Kafka offsets of all partitions in one topic.
type Cut map[int]int64

func (c Cut) Validate(m Manifest) error {
	if len(c) != len(m.Owners) {
		return errors.New("cut must include every source partition")
	}
	for p := range m.Owners {
		if n, ok := c[p]; !ok || n < 0 {
			return fmt.Errorf("missing or negative offset for partition %d", p)
		}
	}
	return nil
}

// Covers returns whether each requested partition has reached its exclusive offset.
func (c Cut) Covers(required Cut) bool {
	for p, n := range required {
		if have, ok := c[p]; !ok || have < n {
			return false
		}
	}
	return true
}
