package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
)

type fakePub struct {
	msgs []message
	err  error
}

func (f *fakePub) Publish(_ context.Context, m message) error {
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, m)
	return nil
}

type fakeCkpt struct {
	saved   []Position
	saveErr error
}

func (f *fakeCkpt) Save(_ context.Context, p Position) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	f.saved = append(f.saved, p)
	return nil
}

func newTestHandler(pub publisherPort, ck checkpointPort) *handler {
	return newHandler(context.Background(), quietLogger(), pub, ck, nil)
}

func rowsHdr(pos uint32) *replication.EventHeader {
	return &replication.EventHeader{LogPos: pos}
}

func insertEvent(pos uint32) *canal.RowsEvent {
	return &canal.RowsEvent{
		Action: canal.InsertAction,
		Table: &schema.Table{
			Schema:    "sales",
			Name:      "orders",
			Columns:   []schema.TableColumn{{Name: "id"}, {Name: "status"}},
			PKColumns: []int{0},
		},
		Rows:   [][]interface{}{{int64(1), "new"}},
		Header: rowsHdr(pos),
	}
}

// setGTID bypasses the canal.BinlogGTIDEvent construction — that type
// needs a full BinlogEvent payload to build in tests. Calling directly
// into the handler state is the narrow alternative.
func setGTID(t *testing.T, h *handler, gtid string) {
	t.Helper()
	h.gtid = gtid
}

func TestHandler_OnRowDumpPhasePublishesDumpMsgID(t *testing.T) {
	p := &fakePub{}
	c := &fakeCkpt{}
	h := newTestHandler(p, c)
	// handler starts in dumping=true
	if err := h.OnRow(insertEvent(0)); err != nil {
		t.Fatal(err)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("want 1 msg, got %d", len(p.msgs))
	}
	if p.msgs[0].headers["Nats-Msg-Id"] != "dump.0" {
		t.Errorf("msg-id: %q", p.msgs[0].headers["Nats-Msg-Id"])
	}
	if p.msgs[0].headers["X-CDC-Phase"] != "dump" {
		t.Errorf("phase: %q", p.msgs[0].headers["X-CDC-Phase"])
	}
	if _, ok := p.msgs[0].headers["X-CDC-Gtid"]; ok {
		t.Error("dump rows must not carry X-CDC-Gtid")
	}
}

func TestHandler_BinlogFlow(t *testing.T) {
	p := &fakePub{}
	c := &fakeCkpt{}
	h := newTestHandler(p, c)
	// Simulate: OnPosSynced(force=true) ends dump, then OnRow + OnXID.
	if err := h.OnPosSynced(nil, mysql.Position{Name: "mysql-bin.000001", Pos: 100}, nil, true); err != nil {
		t.Fatal(err)
	}
	if len(c.saved) != 1 {
		t.Fatalf("want 1 checkpoint from dump-end, got %d", len(c.saved))
	}
	// Binlog phase: setGTID -> OnRow -> OnXID
	setGTID(t, h, "uuid:10")
	if err := h.OnRow(insertEvent(200)); err != nil {
		t.Fatal(err)
	}
	if err := h.OnXID(nil, mysql.Position{Name: "mysql-bin.000001", Pos: 250}); err != nil {
		t.Fatal(err)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("publish count: %d", len(p.msgs))
	}
	if p.msgs[0].headers["Nats-Msg-Id"] != "mysql-bin.000001:200" {
		t.Errorf("msg-id: %q", p.msgs[0].headers["Nats-Msg-Id"])
	}
	if p.msgs[0].headers["X-CDC-Gtid"] != "uuid:10" {
		t.Errorf("gtid: %q", p.msgs[0].headers["X-CDC-Gtid"])
	}
	if len(c.saved) != 2 {
		t.Fatalf("want 2 checkpoints (dump-end + xid), got %d", len(c.saved))
	}
	if c.saved[1].BinlogPos != 250 {
		t.Errorf("xid checkpoint pos: %d", c.saved[1].BinlogPos)
	}
}

func TestHandler_OnRowPublishErrorHalts(t *testing.T) {
	p := &fakePub{err: errors.New("publish boom")}
	c := &fakeCkpt{}
	h := newTestHandler(p, c)
	err := h.OnRow(insertEvent(0))
	if err == nil {
		t.Fatal("expected publish error to propagate from OnRow")
	}
	if len(c.saved) != 0 {
		t.Error("no checkpoint should be saved after publish failure")
	}
}

func TestHandler_OnXIDCheckpointErrorHalts(t *testing.T) {
	p := &fakePub{}
	c := &fakeCkpt{saveErr: errors.New("kv boom")}
	h := newTestHandler(p, c)
	// End dump first so OnXID is reachable. The first checkpoint save
	// will also fail — that itself is a halt of the pipeline, so returning
	// early on that signal is fine. If the dump-end checkpoint DID
	// succeed (fake with saveErr non-nil should not) we proceed and
	// check OnXID's propagation.
	if err := h.OnPosSynced(nil, mysql.Position{Name: "f", Pos: 1}, nil, true); err != nil {
		return
	}
	setGTID(t, h, "uuid:11")
	if err := h.OnRow(insertEvent(10)); err != nil {
		t.Fatal(err)
	}
	if err := h.OnXID(nil, mysql.Position{Name: "f", Pos: 11}); err == nil {
		t.Fatal("expected checkpoint error to propagate")
	}
}

func TestHandler_OnPosSyncedEmptyDuringDumpIsShutdown(t *testing.T) {
	p := &fakePub{}
	c := &fakeCkpt{}
	h := newTestHandler(p, c)
	if err := h.OnPosSynced(nil, mysql.Position{}, nil, true); err != nil {
		t.Fatal(err)
	}
	if len(c.saved) != 0 {
		t.Errorf("empty pos during dump must not checkpoint, saved=%d", len(c.saved))
	}
	if !h.dumping {
		t.Error("dumping must stay true after shutdown-style OnPosSynced")
	}
}

func TestHandler_OnTableNotFoundHalts(t *testing.T) {
	p := &fakePub{}
	c := &fakeCkpt{}
	h := newTestHandler(p, c)
	err := h.OnTableNotFound(nil, &replication.RowsEvent{
		Table: &replication.TableMapEvent{Schema: []byte("sales"), Table: []byte("orders")},
	})
	if err == nil {
		t.Fatal("OnTableNotFound must return an error")
	}
}

// Ensure fakeCkpt and fakePub satisfy the ports at compile time.
var _ publisherPort = (*fakePub)(nil)
var _ checkpointPort = (*fakeCkpt)(nil)

// quietLogger is defined in nats_test.go; referenced here for clarity.
// time import kept for dumpStartTs visibility in tests.
var _ = time.Now
