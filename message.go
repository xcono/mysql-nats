package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
)

// Phase values for X-CDC-Phase header.
const (
	phaseBinlog = "binlog"
	phaseDump   = "dump"
)

// Subject is the single firehose. Spec §7 hardcodes this.
const Subject = "cdc.binlog"

// Header names (spec §5).
const (
	hdrPhase = "X-CDC-Phase"
	hdrTs    = "X-CDC-Ts"
	hdrGtid  = "X-CDC-Gtid"
	hdrMsgID = "Nats-Msg-Id"
)

// eventLocator uniquely identifies an event in the binlog (for Nats-Msg-Id).
type eventLocator struct {
	file string
	pos  uint32
}

// message is the in-memory shape the publisher takes. Fields are
// deliberately small — the body is already encoded.
type message struct {
	body    []byte
	headers map[string]string
}

// dumpSeqFn lets the caller (handler) own monotonic state.
type dumpSeqFn func() uint64

// messagesFromEvent turns one canal.RowsEvent into N messages — one per
// logical row. For update events where Rows is before/after pairs, each
// pair yields one message.
//
// phase is phaseBinlog or phaseDump. gtid is empty for dump rows (the
// X-CDC-Gtid header is omitted). ts is the X-CDC-Ts value.
// loc is used only for binlog rows; dumpSeq is used only for dump rows.
func messagesFromEvent(
	ev *canal.RowsEvent,
	phase string,
	gtid string,
	ts time.Time,
	loc eventLocator,
	nextDumpSeq dumpSeqFn,
) ([]message, error) {
	if ev == nil || ev.Table == nil {
		return nil, fmt.Errorf("messagesFromEvent: nil event or table")
	}
	pairs, err := splitRows(ev)
	if err != nil {
		return nil, err
	}
	out := make([]message, 0, len(pairs))
	for _, p := range pairs {
		body, err := encodeBody(ev, p.before, p.after)
		if err != nil {
			return nil, err
		}
		h := map[string]string{
			hdrPhase: phase,
			hdrTs:    ts.UTC().Format(time.RFC3339),
		}
		switch phase {
		case phaseBinlog:
			h[hdrMsgID] = fmt.Sprintf("%s:%d", loc.file, loc.pos)
			if gtid != "" {
				h[hdrGtid] = gtid
			}
		case phaseDump:
			h[hdrMsgID] = fmt.Sprintf("dump.%d", nextDumpSeq())
		default:
			return nil, fmt.Errorf("unknown phase %q", phase)
		}
		out = append(out, message{body: body, headers: h})
	}
	return out, nil
}

type rowPair struct {
	before []interface{}
	after  []interface{}
}

func splitRows(ev *canal.RowsEvent) ([]rowPair, error) {
	switch ev.Action {
	case canal.InsertAction:
		out := make([]rowPair, len(ev.Rows))
		for i, r := range ev.Rows {
			out[i] = rowPair{before: nil, after: r}
		}
		return out, nil
	case canal.DeleteAction:
		out := make([]rowPair, len(ev.Rows))
		for i, r := range ev.Rows {
			out[i] = rowPair{before: r, after: nil}
		}
		return out, nil
	case canal.UpdateAction:
		if len(ev.Rows)%2 != 0 {
			return nil, fmt.Errorf("update event has odd row count %d", len(ev.Rows))
		}
		out := make([]rowPair, len(ev.Rows)/2)
		for i := 0; i < len(ev.Rows); i += 2 {
			out[i/2] = rowPair{before: ev.Rows[i], after: ev.Rows[i+1]}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown canal action %q", ev.Action)
	}
}

type bodyShape struct {
	Schema string         `json:"schema"`
	Table  string         `json:"table"`
	Action string         `json:"action"`
	PK     []interface{}  `json:"pk"`
	Before map[string]any `json:"before"`
	After  map[string]any `json:"after"`
}

func encodeBody(ev *canal.RowsEvent, before, after []interface{}) ([]byte, error) {
	pkRow := after
	if pkRow == nil {
		pkRow = before
	}
	pk, err := extractPK(ev, pkRow)
	if err != nil {
		return nil, err
	}
	b := bodyShape{
		Schema: ev.Table.Schema,
		Table:  ev.Table.Name,
		Action: ev.Action, // canal.{Insert,Update,Delete}Action == "insert"/"update"/"delete"
		PK:     pk,
		Before: rowToMap(ev, before),
		After:  rowToMap(ev, after),
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false) // spec §5.1: machine-to-machine wire; don't mangle <, >, &
	if err := enc.Encode(b); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func rowToMap(ev *canal.RowsEvent, row []interface{}) map[string]any {
	if row == nil {
		return nil
	}
	m := make(map[string]any, len(ev.Table.Columns))
	for i, col := range ev.Table.Columns {
		if i >= len(row) {
			break
		}
		m[col.Name] = row[i]
	}
	return m
}

func extractPK(ev *canal.RowsEvent, row []interface{}) ([]interface{}, error) {
	if len(ev.Table.PKColumns) == 0 {
		return nil, fmt.Errorf("table %s.%s has no primary key", ev.Table.Schema, ev.Table.Name)
	}
	pk := make([]interface{}, 0, len(ev.Table.PKColumns))
	for _, idx := range ev.Table.PKColumns {
		if idx >= len(row) {
			return nil, fmt.Errorf("pk column %d out of range (row len %d)", idx, len(row))
		}
		pk = append(pk, row[idx])
	}
	return pk, nil
}
