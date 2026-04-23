package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type fakeKV struct {
	data   map[string][]byte
	getErr error
	putErr error
}

func newFakeKV() *fakeKV { return &fakeKV{data: map[string][]byte{}} }

func (f *fakeKV) Get(_ context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	v, ok := f.data[key]
	if !ok {
		return nil, errKeyNotFound
	}
	return v, nil
}

func (f *fakeKV) Put(_ context.Context, key string, value []byte) error {
	if f.putErr != nil {
		return f.putErr
	}
	f.data[key] = value
	return nil
}

func TestCheckpoint_LoadEmpty(t *testing.T) {
	c := NewCheckpoint(newFakeKV())
	pos, found, err := c.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if found {
		t.Errorf("want found=false on empty KV, got pos=%+v", pos)
	}
}

func TestCheckpoint_SaveThenLoad(t *testing.T) {
	c := NewCheckpoint(newFakeKV())
	want := Position{GTIDSet: "uuid:1-5", BinlogFile: "mysql-bin.000001", BinlogPos: 4096}
	if err := c.Save(context.Background(), want); err != nil {
		t.Fatal(err)
	}
	got, found, err := c.Load(context.Background())
	if err != nil || !found {
		t.Fatalf("Load: err=%v found=%v", err, found)
	}
	if got != want {
		t.Errorf("got %+v want %+v", got, want)
	}
}

func TestCheckpoint_LoadDecodeError(t *testing.T) {
	f := newFakeKV()
	f.data[checkpointKey] = []byte("not json")
	_, _, err := NewCheckpoint(f).Load(context.Background())
	if err == nil || !strings.Contains(err.Error(), "decode") {
		t.Errorf("want decode error, got %v", err)
	}
}

func TestCheckpoint_SavePropagatesPutErr(t *testing.T) {
	f := newFakeKV()
	f.putErr = errors.New("boom")
	err := NewCheckpoint(f).Save(context.Background(), Position{GTIDSet: "x"})
	if err == nil {
		t.Fatal("expected put error to surface")
	}
}
