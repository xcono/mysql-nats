package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cdc-bus:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "", "path to JSON config")
	flag.Parse()
	if *cfgPath == "" {
		return fmt.Errorf("required flag: -config")
	}

	cfg, err := Load(*cfgPath)
	if err != nil {
		return err
	}

	log := newLogger(cfg.App.LogLevel)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Boot NATS first — cheap local server, no external dependency.
	rt, err := StartRuntime(ctx, cfg.NATS, log)
	if err != nil {
		return err
	}
	defer rt.Close()

	ckpt := NewCheckpoint(rt.KVPort())

	// Load checkpoint. If present, we resume with StartFromGTID; if absent,
	// we do canal.Dump() + Run.
	pos, found, err := ckpt.Load(ctx)
	if err != nil {
		return err
	}

	c, err := newCanal(cfg.Canal)
	if err != nil {
		return err
	}
	defer c.Close()

	h := newHandler(ctx, log, rt, ckpt, c)
	// Seed the handler's binlog file so the first OnRow in the resume path
	// has something to reference before the first OnRotate.
	if found {
		h.binlogFileName = pos.BinlogFile
		h.dumping = false
	}
	c.SetEventHandler(h)

	// canal.Run / StartFromGTID block without watching ctx. Close the
	// canal on cancellation so the blocking call unblocks and run()
	// returns. c.Close is idempotent with the deferred call above.
	go func() {
		<-ctx.Done()
		log.Info("shutdown signal received; closing canal")
		c.Close()
	}()

	if found {
		gset, err := mysql.ParseGTIDSet("mysql", pos.GTIDSet)
		if err != nil {
			return fmt.Errorf("parse checkpoint gtid_set %q: %w", pos.GTIDSet, err)
		}
		log.Info("resuming from checkpoint",
			"gtid_set", pos.GTIDSet,
			"binlog_file", pos.BinlogFile,
			"binlog_pos", pos.BinlogPos,
		)
		if err := c.StartFromGTID(gset); err != nil && !isContextDone(ctx, err) {
			return err
		}
	} else {
		log.Info("no checkpoint; fresh dump + run")
		if err := c.Run(); err != nil && !isContextDone(ctx, err) {
			return err
		}
	}

	log.Info("shutdown complete")
	return nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	_ = lvl.UnmarshalText([]byte(strings.ToUpper(level))) // "info" → INFO; bad value leaves lvl=INFO (zero)
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}

func newCanal(cc CanalConfig) (*canal.Canal, error) {
	conf := canal.NewDefaultConfig()
	conf.Addr = cc.Addr
	conf.User = cc.User
	conf.Password = cc.Password
	conf.ServerID = cc.ServerID
	conf.Dump.ExecutionPath = cc.DumpPath
	conf.Dump.Databases = cc.DumpDatabases
	conf.Dump.SkipMasterData = true // avoids FLUSH TABLES / RELOAD requirement path
	conf.IncludeTableRegex = make([]string, 0, len(cc.IncludeTableRegex))
	for _, r := range cc.IncludeTableRegex {
		if _, err := regexp.Compile(r); err != nil {
			return nil, fmt.Errorf("include_table_regex %q: %w", r, err)
		}
		conf.IncludeTableRegex = append(conf.IncludeTableRegex, r)
	}
	return canal.NewCanal(conf)
}

func isContextDone(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) {
		return true
	}
	// Canal wraps driver errors without preserving sentinels; fall back to
	// substring match on the canonical text so SIGINT-during-canal-IO is
	// still treated as shutdown.
	msg := err.Error()
	return strings.Contains(msg, context.Canceled.Error()) ||
		strings.Contains(msg, "use of closed network connection")
}
