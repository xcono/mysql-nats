package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func validConfigJSON() string {
	return `{
  "canal": {
    "addr": "127.0.0.1:3306",
    "user": "sales",
    "password": "sales",
    "server_id": 3001,
    "dump_path": "/usr/bin/mysqldump",
    "dump_databases": ["sales"],
    "include_table_regex": ["sales\\..*"]
  },
  "nats": {
    "store_dir": "/tmp/cdc-nats",
    "listen_addr": "127.0.0.1:4222",
    "stream": {"name": "cdc_binlog", "max_bytes": 1073741824, "max_age": "24h"},
    "kv_bucket": "cdc_checkpoint",
    "duplicates_window": "5m"
  },
  "app": {"log_level": "info"}
}`
}

func parseValidConfig(t *testing.T) Config {
	t.Helper()
	var c Config
	if err := json.Unmarshal([]byte(validConfigJSON()), &c); err != nil {
		t.Fatalf("unmarshal valid config: %v", err)
	}
	return c
}

func TestValidate_Accepts(t *testing.T) {
	c := parseValidConfig(t)
	if err := c.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestValidate_RejectsMissingFields(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Config)
		want string
	}{
		{"addr", func(c *Config) { c.Canal.Addr = "" }, "canal.addr"},
		{"user", func(c *Config) { c.Canal.User = "" }, "canal.user"},
		{"password", func(c *Config) { c.Canal.Password = "" }, "canal.password"},
		{"server_id", func(c *Config) { c.Canal.ServerID = 0 }, "canal.server_id"},
		{"dump_path", func(c *Config) { c.Canal.DumpPath = "" }, "canal.dump_path"},
		{"dump_databases", func(c *Config) { c.Canal.DumpDatabases = nil }, "canal.dump_databases"},
		{"include_table_regex", func(c *Config) { c.Canal.IncludeTableRegex = nil }, "canal.include_table_regex"},
		{"store_dir", func(c *Config) { c.NATS.StoreDir = "" }, "nats.store_dir"},
		{"listen_addr", func(c *Config) { c.NATS.ListenAddr = "" }, "nats.listen_addr"},
		{"stream.name", func(c *Config) { c.NATS.Stream.Name = "" }, "nats.stream.name"},
		{"stream.max_bytes", func(c *Config) { c.NATS.Stream.MaxBytes = 0 }, "nats.stream.max_bytes"},
		{"stream.max_age", func(c *Config) { c.NATS.Stream.MaxAge = 0 }, "nats.stream.max_age"},
		{"kv_bucket", func(c *Config) { c.NATS.KVBucket = "" }, "nats.kv_bucket"},
		{"duplicates_window", func(c *Config) { c.NATS.DuplicatesWindow = 0 }, "nats.duplicates_window"},
		{"log_level", func(c *Config) { c.App.LogLevel = "" }, "app.log_level"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := parseValidConfig(t)
			tc.mut(&c)
			err := c.Validate()
			if err == nil {
				t.Fatalf("expected validation error mentioning %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q should mention %q", err.Error(), tc.want)
			}
		})
	}
}

func TestDuration_UnmarshalRejectsGarbage(t *testing.T) {
	var c Config
	err := json.Unmarshal([]byte(`{"nats":{"duplicates_window":"banana"}}`), &c)
	if err == nil {
		t.Fatal("expected unmarshal error on malformed duration")
	}
}

func TestLoad_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.json")
	if err := os.WriteFile(path, []byte(validConfigJSON()), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Canal.Addr != "127.0.0.1:3306" {
		t.Errorf("Load produced unexpected struct: %+v", c)
	}
}

func TestLoad_MissingFile(t *testing.T) {
	_, err := Load("/nonexistent/cfg.json")
	if err == nil {
		t.Fatal("expected error for missing file")
	}
}
