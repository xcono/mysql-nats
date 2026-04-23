package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
)

func tableOrders() *schema.Table {
	return &schema.Table{
		Schema:    "sales",
		Name:      "orders",
		Columns:   []schema.TableColumn{{Name: "id"}, {Name: "status"}},
		PKColumns: []int{0},
	}
}

func TestMessageFromRow_Insert(t *testing.T) {
	ts := time.Date(2026, 4, 21, 13, 45, 12, 0, time.UTC)
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tableOrders(),
		Rows:   [][]interface{}{{int64(123), "pending"}},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:1", ts, eventLocator{file: "mysql-bin.000001", pos: 4096}, nil)
	if err != nil {
		t.Fatalf("messagesFromEvent: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("want 1 message, got %d", len(msgs))
	}
	m := msgs[0]
	if m.headers["Nats-Msg-Id"] != "mysql-bin.000001:4096" {
		t.Errorf("msg-id: %q", m.headers["Nats-Msg-Id"])
	}
	if m.headers["X-CDC-Gtid"] != "uuid:1" {
		t.Errorf("gtid header: %q", m.headers["X-CDC-Gtid"])
	}
	if m.headers["X-CDC-Phase"] != "binlog" {
		t.Errorf("phase: %q", m.headers["X-CDC-Phase"])
	}
	if m.headers["X-CDC-Ts"] != "2026-04-21T13:45:12Z" {
		t.Errorf("ts: %q", m.headers["X-CDC-Ts"])
	}
	var body map[string]any
	if err := json.Unmarshal(m.body, &body); err != nil {
		t.Fatalf("body not valid JSON: %v", err)
	}
	if body["action"] != "insert" {
		t.Errorf("action: %v", body["action"])
	}
	if body["before"] != nil {
		t.Errorf("insert should have nil before: %v", body["before"])
	}
	after, _ := body["after"].(map[string]any)
	if after["status"] != "pending" {
		t.Errorf("after.status: %v", after["status"])
	}
}

func TestMessageFromRow_Update(t *testing.T) {
	ev := &canal.RowsEvent{
		Action: canal.UpdateAction,
		Table:  tableOrders(),
		Rows: [][]interface{}{
			{int64(123), "pending"},
			{int64(123), "paid"},
		},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:2", time.Unix(0, 0).UTC(), eventLocator{file: "f", pos: 10}, nil)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("err=%v, got %d msgs", err, len(msgs))
	}
	var b bodyShape
	if err := json.Unmarshal(msgs[0].body, &b); err != nil {
		t.Fatal(err)
	}
	if b.Action != "update" || b.Before["status"] != "pending" || b.After["status"] != "paid" {
		t.Errorf("update body wrong: %+v", b)
	}
}

func TestMessageFromRow_Delete(t *testing.T) {
	ev := &canal.RowsEvent{
		Action: canal.DeleteAction,
		Table:  tableOrders(),
		Rows:   [][]interface{}{{int64(123), "paid"}},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:3", time.Unix(0, 0).UTC(), eventLocator{file: "f", pos: 11}, nil)
	if err != nil || len(msgs) != 1 {
		t.Fatal(err)
	}
	var b bodyShape
	json.Unmarshal(msgs[0].body, &b)
	if b.Action != "delete" || b.After != nil || b.Before["status"] != "paid" {
		t.Errorf("delete body wrong: %+v", b)
	}
}

func TestMessageFromRow_CompositePK(t *testing.T) {
	tbl := &schema.Table{
		Schema:    "sales",
		Name:      "order_lines",
		Columns:   []schema.TableColumn{{Name: "order_id"}, {Name: "seq"}, {Name: "qty"}},
		PKColumns: []int{0, 1},
	}
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tbl,
		Rows:   [][]interface{}{{int64(7), int64(0), int64(5)}},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:4", time.Unix(0, 0).UTC(), eventLocator{file: "f", pos: 12}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var b bodyShape
	json.Unmarshal(msgs[0].body, &b)
	if len(b.PK) != 2 || b.PK[0] != float64(7) || b.PK[1] != float64(0) {
		t.Errorf("composite PK wrong: %+v", b.PK)
	}
}

func TestMessageFromRow_MultipleInsertsYieldMultipleMessages(t *testing.T) {
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tableOrders(),
		Rows: [][]interface{}{
			{int64(1), "a"},
			{int64(2), "b"},
			{int64(3), "c"},
		},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:5", time.Unix(0, 0).UTC(), eventLocator{file: "f", pos: 20}, nil)
	if err != nil || len(msgs) != 3 {
		t.Fatalf("want 3 msgs, got %d (err=%v)", len(msgs), err)
	}
}

func TestMessageFromRow_DumpPhase(t *testing.T) {
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tableOrders(),
		Rows:   [][]interface{}{{int64(1), "a"}, {int64(2), "b"}},
	}
	var seq uint64
	next := func() uint64 { s := seq; seq++; return s }
	msgs, err := messagesFromEvent(ev, phaseDump, "", time.Unix(0, 0).UTC(), eventLocator{}, next)
	if err != nil || len(msgs) != 2 {
		t.Fatal(err)
	}
	if msgs[0].headers["Nats-Msg-Id"] != "dump.0" || msgs[1].headers["Nats-Msg-Id"] != "dump.1" {
		t.Errorf("dump msg-ids: %q, %q", msgs[0].headers["Nats-Msg-Id"], msgs[1].headers["Nats-Msg-Id"])
	}
	if _, ok := msgs[0].headers["X-CDC-Gtid"]; ok {
		t.Error("dump rows must not carry X-CDC-Gtid")
	}
	if msgs[0].headers["X-CDC-Phase"] != "dump" {
		t.Errorf("phase: %q", msgs[0].headers["X-CDC-Phase"])
	}
}

func TestMessageFromRow_NoHTMLEscape(t *testing.T) {
	// Spec §5.1: SetEscapeHTML(false). Raw <, >, & pass through unchanged
	// so consumers see exactly what MySQL stored. Assert they survive,
	// and the escape sequences don't appear.
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tableOrders(),
		Rows:   [][]interface{}{{int64(1), `<html> & "quoted"`}},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:6", time.Unix(0, 0).UTC(), eventLocator{file: "f", pos: 30}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := string(msgs[0].body)
	// SetEscapeHTML(false) means <, >, & pass through as themselves
	// rather than as < / > / &.
	if !strings.Contains(s, `<html>`) || !strings.Contains(s, ` & `) {
		t.Errorf("raw HTML chars should pass through unchanged: %s", s)
	}
	// Result must still be valid JSON.
	var v any
	if err := json.Unmarshal(msgs[0].body, &v); err != nil {
		t.Errorf("body not valid JSON: %v\n%s", err, s)
	}
}

func TestMessageFromRow_TimestampToUTCSeconds(t *testing.T) {
	loc, _ := time.LoadLocation("America/New_York")
	ts := time.Date(2026, 4, 21, 9, 45, 12, 500_000_000, loc) // 13:45:12Z + 0.5s
	ev := &canal.RowsEvent{
		Action: canal.InsertAction,
		Table:  tableOrders(),
		Rows:   [][]interface{}{{int64(1), "x"}},
	}
	msgs, err := messagesFromEvent(ev, phaseBinlog, "uuid:7", ts, eventLocator{file: "f", pos: 40}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if msgs[0].headers["X-CDC-Ts"] != "2026-04-21T13:45:12Z" {
		t.Errorf("X-CDC-Ts should render UTC seconds, got %q", msgs[0].headers["X-CDC-Ts"])
	}
}
