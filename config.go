package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Config is the on-disk JSON form. See spec §7. Every required field is
// non-zero; there are no implicit defaults.
type Config struct {
	Canal CanalConfig `json:"canal"`
	NATS  NATSConfig  `json:"nats"`
	App   AppConfig   `json:"app"`
}

type CanalConfig struct {
	Addr              string   `json:"addr"`
	User              string   `json:"user"`
	Password          string   `json:"password"`
	ServerID          uint32   `json:"server_id"`
	DumpPath          string   `json:"dump_path"`
	DumpDatabases     []string `json:"dump_databases"`
	IncludeTableRegex []string `json:"include_table_regex"`
}

type NATSConfig struct {
	StoreDir         string       `json:"store_dir"`
	ListenAddr       string       `json:"listen_addr"`
	Stream           StreamConfig `json:"stream"`
	KVBucket         string       `json:"kv_bucket"`
	DuplicatesWindow Duration     `json:"duplicates_window"`
}

type StreamConfig struct {
	Name     string   `json:"name"`
	MaxBytes int64    `json:"max_bytes"`
	MaxAge   Duration `json:"max_age"`
}

type AppConfig struct {
	LogLevel string `json:"log_level"`
}

// Duration is a time.Duration that JSON-unmarshals from a Go duration
// string ("5m", "24h") so configs stay readable.
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

// Load reads and validates a JSON config from path.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Validate checks every required field. Missing fields produce a single
// error that lists all missing paths so the operator sees the full
// picture, not a one-at-a-time fix cycle.
func (c Config) Validate() error {
	var missing []string
	req := func(cond bool, field string) {
		if !cond {
			missing = append(missing, field)
		}
	}
	req(c.Canal.Addr != "", "canal.addr")
	req(c.Canal.User != "", "canal.user")
	req(c.Canal.Password != "", "canal.password")
	req(c.Canal.ServerID != 0, "canal.server_id")
	req(c.Canal.DumpPath != "", "canal.dump_path")
	req(len(c.Canal.DumpDatabases) > 0, "canal.dump_databases")
	req(len(c.Canal.IncludeTableRegex) > 0, "canal.include_table_regex")
	req(c.NATS.StoreDir != "", "nats.store_dir")
	req(c.NATS.ListenAddr != "", "nats.listen_addr")
	req(c.NATS.Stream.Name != "", "nats.stream.name")
	req(c.NATS.Stream.MaxBytes > 0, "nats.stream.max_bytes")
	req(c.NATS.Stream.MaxAge.Std() > 0, "nats.stream.max_age")
	req(c.NATS.KVBucket != "", "nats.kv_bucket")
	req(c.NATS.DuplicatesWindow.Std() > 0, "nats.duplicates_window")
	req(c.App.LogLevel != "", "app.log_level")
	if len(missing) > 0 {
		return fmt.Errorf("config: missing required fields: %v", missing)
	}
	return nil
}
