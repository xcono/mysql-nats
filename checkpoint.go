package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// checkpointKey is the single KV key. One bus, one position.
const checkpointKey = "position"

// errKeyNotFound is returned by a kvPort when the key is absent. The
// adapter in nats.go translates jetstream.ErrKeyNotFound to this.
var errKeyNotFound = errors.New("key not found")

// Position records where the binlog reader is, such that canal's
// StartFromGTID can resume the deltas after it. GTIDSet is the full
// running executed set, not just the latest commit — storing only the
// latest GTID makes MySQL replay every other committed GTID on restart.
type Position struct {
	GTIDSet    string `json:"gtid_set"`
	BinlogFile string `json:"binlog_file"`
	BinlogPos  uint32 `json:"binlog_pos"`
}

// kvPort is the narrow KV surface the checkpoint needs.
type kvPort interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
}

// Checkpoint wraps a kvPort with JSON encoding and the three-way load
// return (position, found, error).
type Checkpoint struct{ kv kvPort }

func NewCheckpoint(kv kvPort) *Checkpoint { return &Checkpoint{kv: kv} }

// Load returns (pos, true, nil) if a position is recorded, (zero, false,
// nil) if not. Any other failure propagates.
func (c *Checkpoint) Load(ctx context.Context) (Position, bool, error) {
	data, err := c.kv.Get(ctx, checkpointKey)
	if err != nil {
		if errors.Is(err, errKeyNotFound) {
			return Position{}, false, nil
		}
		return Position{}, false, fmt.Errorf("checkpoint get: %w", err)
	}
	var p Position
	if err := json.Unmarshal(data, &p); err != nil {
		return Position{}, false, fmt.Errorf("checkpoint decode (payload=%q): %w", data, err)
	}
	return p, true, nil
}

func (c *Checkpoint) Save(ctx context.Context, p Position) error {
	data, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("checkpoint encode: %w", err)
	}
	if err := c.kv.Put(ctx, checkpointKey, data); err != nil {
		return fmt.Errorf("checkpoint put: %w", err)
	}
	return nil
}
