package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// publisherPort is the narrow surface the handler needs from Runtime.
type publisherPort interface {
	Publish(ctx context.Context, m message) error
}

// checkpointPort is the narrow surface the handler needs from Checkpoint.
type checkpointPort interface {
	Save(ctx context.Context, p Position) error
}

// gtidSource is canal.Canal.SyncedGTIDSet as a one-method interface so
// tests can skip canal entirely. Nil is valid — the handler falls back
// to the single-XID GTID, which is fine for unit tests.
type gtidSource interface {
	SyncedGTIDSet() mysql.GTIDSet
}

// handler implements canal.EventHandler. It buffers no row data:
// OnRow publishes immediately; OnXID only checkpoints.
//
// All state is mutated only from canal's single dispatch goroutine.
type handler struct {
	canal.DummyEventHandler
	ctx  context.Context
	log  *slog.Logger
	pub  publisherPort
	ckpt checkpointPort
	gsrc gtidSource

	// gtid is the GTID of the currently-open transaction (binlog phase).
	gtid string

	// dumping is true until OnPosSynced(force=true) with a valid position
	// or the first OnGTID clears it.
	dumping     bool
	dumpSeq     uint64
	dumpStartTs time.Time

	// binlogFileName is tracked via OnRotate, OnXID, OnPosSynced, OnDDL
	// so OnRow can build a correct Nats-Msg-Id = <file>:<pos>.
	binlogFileName string
}

func newHandler(ctx context.Context, log *slog.Logger, pub publisherPort, ckpt checkpointPort, gsrc gtidSource) *handler {
	return &handler{
		ctx:         ctx,
		log:         log,
		pub:         pub,
		ckpt:        ckpt,
		gsrc:        gsrc,
		dumping:     true,
		dumpStartTs: time.Now().UTC(),
	}
}

// OnGTID fires at the BEGIN of each transaction. It also marks the end
// of the dump phase on a resume path (dump phase never fires OnGTID).
func (h *handler) OnGTID(_ *replication.EventHeader, ev mysql.BinlogGTIDEvent) error {
	h.dumping = false
	set, err := ev.GTIDNext()
	if err != nil {
		return err
	}
	h.gtid = set.String()
	return nil
}

// OnRow publishes one message per row. Dump and binlog phases both go
// through here; phase selection determines msg-id shape and headers.
func (h *handler) OnRow(e *canal.RowsEvent) error {
	phase := phaseBinlog
	var ts time.Time
	gtid := h.gtid
	var loc eventLocator
	nextSeq := h.nextDumpSeq
	if h.dumping {
		phase = phaseDump
		ts = h.dumpStartTs
		gtid = ""
	} else {
		if e.Header == nil {
			return fmt.Errorf("OnRow: canal row event missing header (binlog phase)")
		}
		ts = time.Unix(int64(e.Header.Timestamp), 0).UTC()
		loc = eventLocator{file: h.binlogFileName, pos: e.Header.LogPos}
	}
	msgs, err := messagesFromEvent(e, phase, gtid, ts, loc, nextSeq)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if err := h.pub.Publish(h.ctx, m); err != nil {
			return err
		}
	}
	return nil
}

func (h *handler) nextDumpSeq() uint64 {
	s := h.dumpSeq
	h.dumpSeq++
	return s
}

// OnXID is the transaction commit marker. Writes the checkpoint and
// clears the cached GTID. Does not publish — OnRow already did.
func (h *handler) OnXID(_ *replication.EventHeader, nextPos mysql.Position) error {
	defer func() { h.gtid = "" }()
	h.binlogFileName = nextPos.Name
	gtidSet := h.gtid
	if h.gsrc != nil {
		if s := h.gsrc.SyncedGTIDSet(); s != nil {
			gtidSet = s.String()
		}
	}
	return h.ckpt.Save(h.ctx, Position{
		GTIDSet:    gtidSet,
		BinlogFile: nextPos.Name,
		BinlogPos:  nextPos.Pos,
	})
}

// OnPosSynced fires with force=true at end-of-dump. Writes the first
// checkpoint and flips out of dumping. Empty position = canal shutdown
// mid-dump; leave dumping=true so the next start re-dumps.
func (h *handler) OnPosSynced(_ *replication.EventHeader, pos mysql.Position, set mysql.GTIDSet, force bool) error {
	if !h.dumping || !force {
		return nil
	}
	if pos.Name == "" && pos.Pos == 0 {
		h.log.Warn("OnPosSynced(force=true) during dump without a valid position; treating as shutdown",
			"ctx_err", h.ctx.Err())
		return nil
	}
	gtidSet := ""
	if set != nil {
		gtidSet = set.String()
	}
	if err := h.ckpt.Save(h.ctx, Position{
		GTIDSet:    gtidSet,
		BinlogFile: pos.Name,
		BinlogPos:  pos.Pos,
	}); err != nil {
		return err
	}
	h.log.Info("dump complete; transitioning to binlog",
		"gtid_set", gtidSet,
		"binlog_file", pos.Name,
		"binlog_pos", pos.Pos,
		"dump_rows", h.dumpSeq,
	)
	h.dumping = false
	h.binlogFileName = pos.Name
	return nil
}

// OnDDL logs the DDL and clears cached GTID; no message emitted.
func (h *handler) OnDDL(_ *replication.EventHeader, nextPos mysql.Position, qe *replication.QueryEvent) error {
	h.log.Info("ddl",
		"gtid", h.gtid,
		"schema", string(qe.Schema),
		"query", string(qe.Query),
		"binlog_file", nextPos.Name,
		"binlog_pos", nextPos.Pos,
	)
	h.gtid = ""
	h.binlogFileName = nextPos.Name
	return nil
}

// OnRotate records the new binlog file so subsequent OnRow events can
// build a correct Nats-Msg-Id.
func (h *handler) OnRotate(_ *replication.EventHeader, e *replication.RotateEvent) error {
	h.binlogFileName = string(e.NextLogName)
	h.log.Info("binlog rotate", "next_file", h.binlogFileName, "next_pos", e.Position)
	return nil
}

// OnTableNotFound halts the pipeline (fail-stop per spec §4).
func (h *handler) OnTableNotFound(_ *replication.EventHeader, ev *replication.RowsEvent) error {
	return fmt.Errorf("row event references a table that no longer exists: %s.%s (gtid=%s)",
		ev.Table.Schema, ev.Table.Table, h.gtid)
}

func (h *handler) String() string { return "cdc-bus" }
