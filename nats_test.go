package main

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func embeddedCfg(t *testing.T) NATSConfig {
	t.Helper()
	return NATSConfig{
		StoreDir:   filepath.Join(t.TempDir(), "nats"),
		ListenAddr: "127.0.0.1:0",
		Stream: StreamConfig{
			Name:     "cdc_binlog",
			MaxBytes: 64 * 1024 * 1024,
			MaxAge:   Duration(10 * time.Minute),
		},
		KVBucket:         "cdc_checkpoint",
		DuplicatesWindow: Duration(1 * time.Minute),
	}
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRuntime_StartProvisionsStreamAndKV(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := StartRuntime(ctx, embeddedCfg(t), quietLogger())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rt.Close()
	if rt.Stream == nil || rt.KV == nil {
		t.Fatal("stream/KV should be provisioned")
	}
}

func TestRuntime_PublishRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := StartRuntime(ctx, embeddedCfg(t), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	msg := message{
		body:    []byte(`{"hello":"world"}`),
		headers: map[string]string{"Nats-Msg-Id": "m1", "X-CDC-Phase": "binlog"},
	}
	if err := rt.Publish(ctx, msg); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	cons, err := rt.Stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(m.Data()) != `{"hello":"world"}` {
		t.Errorf("body: %q", m.Data())
	}
	if m.Headers().Get("X-CDC-Phase") != "binlog" {
		t.Errorf("header X-CDC-Phase: %q", m.Headers().Get("X-CDC-Phase"))
	}
	m.Ack()
}

func TestRuntime_DedupWindowSuppressesDuplicates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := StartRuntime(ctx, embeddedCfg(t), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	msg := message{
		body:    []byte(`{"n":1}`),
		headers: map[string]string{"Nats-Msg-Id": "same-id"},
	}
	if err := rt.Publish(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if err := rt.Publish(ctx, msg); err != nil {
		t.Fatal(err)
	}
	info, err := rt.Stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 1 {
		t.Errorf("dedup window should keep only 1 message, got %d", info.State.Msgs)
	}
}

func TestRuntime_KVAdapterIsNotFoundMapping(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := StartRuntime(ctx, embeddedCfg(t), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	port := rt.KVPort()
	_, err = port.Get(ctx, "no-such-key")
	if err == nil || err.Error() != errKeyNotFound.Error() {
		t.Errorf("want errKeyNotFound, got %v", err)
	}
}
