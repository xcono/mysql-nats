package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// readyTimeout bounds embedded NATS startup. Normal startup is ms; at
// this limit something is seriously wrong.
const readyTimeout = 10 * time.Second

// Runtime owns everything NATS: the embedded server, the in-process
// client, the JetStream context, the stream, and the KV bucket.
type Runtime struct {
	Server *natsserver.Server
	Conn   *nats.Conn
	JS     jetstream.JetStream
	Stream jetstream.Stream
	KV     jetstream.KeyValue
	log    *slog.Logger
}

// StartRuntime boots the embedded server, connects in-process,
// provisions (or updates) the stream and KV bucket, and returns a ready
// Runtime. On any error, partial resources are released.
func StartRuntime(ctx context.Context, cfg NATSConfig, log *slog.Logger) (*Runtime, error) {
	if err := os.MkdirAll(cfg.StoreDir, 0o755); err != nil {
		return nil, fmt.Errorf("create store_dir: %w", err)
	}
	srv, err := startEmbedded(cfg)
	if err != nil {
		return nil, fmt.Errorf("start embedded nats: %w", err)
	}
	nc, err := nats.Connect("",
		nats.InProcessServer(srv),
		nats.Name("cdc-bus"),
		nats.NoReconnect(),
	)
	if err != nil {
		srv.Shutdown()
		srv.WaitForShutdown()
		return nil, fmt.Errorf("in-process connect: %w", err)
	}
	rt := &Runtime{Server: srv, Conn: nc, log: log}

	js, err := jetstream.New(nc)
	if err != nil {
		rt.Close()
		return nil, fmt.Errorf("jetstream context: %w", err)
	}
	rt.JS = js

	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       cfg.Stream.Name,
		Subjects:   []string{Subject},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		MaxAge:     cfg.Stream.MaxAge.Std(),
		MaxBytes:   cfg.Stream.MaxBytes,
		Replicas:   1,
		Discard:    jetstream.DiscardOld,
		Duplicates: cfg.DuplicatesWindow.Std(),
	})
	if err != nil {
		rt.Close()
		return nil, fmt.Errorf("provision stream: %w", err)
	}
	rt.Stream = stream

	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:   cfg.KVBucket,
		Storage:  jetstream.FileStorage,
		Replicas: 1,
	})
	if err != nil {
		rt.Close()
		return nil, fmt.Errorf("provision kv: %w", err)
	}
	rt.KV = kv

	log.Info("nats ready",
		"stream", cfg.Stream.Name,
		"subject", Subject,
		"kv_bucket", cfg.KVBucket,
		"duplicates_window", cfg.DuplicatesWindow.Std().String(),
	)
	return rt, nil
}

// Close drains the client and stops the embedded server. Safe on nil.
func (r *Runtime) Close() {
	if r == nil {
		return
	}
	if r.Conn != nil && !r.Conn.IsClosed() {
		if err := r.Conn.Drain(); err != nil && r.log != nil {
			r.log.Warn("nats drain error", "err", err)
		}
	}
	if r.Server != nil {
		r.Server.Shutdown()
		r.Server.WaitForShutdown()
	}
}

// Publish sends one message with its msg-id and headers. Synchronous:
// waits for the JetStream ack. Publish errors are fatal to the pipeline
// (spec §4 invariant 5 fail-stop).
func (r *Runtime) Publish(ctx context.Context, m message) error {
	h := nats.Header{}
	for k, v := range m.headers {
		h.Set(k, v)
	}
	nm := &nats.Msg{
		Subject: Subject,
		Header:  h,
		Data:    m.body,
	}
	if _, err := r.JS.PublishMsg(ctx, nm); err != nil {
		return fmt.Errorf("nats publish (msg-id=%s): %w",
			m.headers[hdrMsgID], err)
	}
	return nil
}

// KVPort returns a kvPort (from checkpoint.go) adapter over the
// provisioned KV bucket. Translates jetstream.ErrKeyNotFound to the
// local errKeyNotFound sentinel so checkpoint.Load's three-way return
// works against real KV.
func (r *Runtime) KVPort() kvPort { return kvAdapter{kv: r.KV} }

type kvAdapter struct{ kv jetstream.KeyValue }

func (a kvAdapter) Get(ctx context.Context, key string) ([]byte, error) {
	e, err := a.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, errKeyNotFound
		}
		return nil, err
	}
	return e.Value(), nil
}

func (a kvAdapter) Put(ctx context.Context, key string, value []byte) error {
	_, err := a.kv.Put(ctx, key, value)
	return err
}

func startEmbedded(cfg NATSConfig) (*natsserver.Server, error) {
	host, port, err := splitListenAddr(cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	opts := &natsserver.Options{
		ServerName: "cdc-bus-embedded",
		JetStream:  true,
		StoreDir:   cfg.StoreDir,
		Host:       host,
		Port:       port,
		NoSigs:     true,
	}
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		return nil, err
	}
	srv.ConfigureLogger()
	go srv.Start()
	if !srv.ReadyForConnections(readyTimeout) {
		srv.Shutdown()
		srv.WaitForShutdown()
		return nil, fmt.Errorf("embedded nats not ready after %s", readyTimeout)
	}
	return srv, nil
}

// splitListenAddr maps "host:port" to nats-server's idiom. Port 0
// becomes nats-server's RANDOM_PORT sentinel so tests can use "127.0.0.1:0".
func splitListenAddr(addr string) (string, int, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("listen_addr %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, fmt.Errorf("listen_addr port %q: %w", portStr, err)
	}
	if host == "" {
		host = "0.0.0.0"
	}
	if port == 0 {
		port = natsserver.RANDOM_PORT
	}
	return host, port, nil
}
