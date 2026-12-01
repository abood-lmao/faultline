package kv

import (
	"bytes"
	"testing"
)

func TestApply(t *testing.T) {
	s := New()
	steps := []struct {
		cmd  Command
		want Result
	}{
		{Command{Op: OpGet, Key: "a"}, Result{}},
		{Command{Op: OpPut, Key: "a", Value: "1"}, Result{}},
		{Command{Op: OpGet, Key: "a"}, Result{Value: "1", Found: true}},
		{Command{Op: OpCAS, Key: "a", Old: "2", Value: "3"}, Result{Value: "1", Found: true}},
		{Command{Op: OpCAS, Key: "a", Old: "1", Value: "3"}, Result{Value: "3", Found: true, OK: true}},
		{Command{Op: OpCAS, Key: "missing", Old: "", Value: "x"}, Result{}},
		{Command{Op: OpDelete, Key: "a"}, Result{Found: true}},
		{Command{Op: OpDelete, Key: "a"}, Result{}},
		{Command{Op: OpGet, Key: "a"}, Result{}},
	}
	for i, st := range steps {
		if got := s.Apply(st.cmd); got != st.want {
			t.Fatalf("step %d %+v: got %+v, want %+v", i, st.cmd, got, st.want)
		}
	}
}

func TestSessionAppliesRetryOnce(t *testing.T) {
	s := New()
	put := Command{Op: OpCAS, Key: "n", Old: "0", Value: "1", Client: 7, Seq: 1}
	s.Apply(Command{Op: OpPut, Key: "n", Value: "0"})
	first := s.Apply(put)
	if !first.OK {
		t.Fatalf("first cas failed: %+v", first)
	}
	// Another client changes the key. A retry of the old request must
	// return the original answer instead of running the CAS again.
	s.Apply(Command{Op: OpPut, Key: "n", Value: "0", Client: 8, Seq: 1})
	again := s.Apply(put)
	if again != first {
		t.Fatalf("retry got %+v, want cached %+v", again, first)
	}
	if v, _ := s.Get("n"); v != "0" {
		t.Fatalf("retry re-applied: n=%q", v)
	}
	s.Apply(Command{Op: OpPut, Key: "n", Value: "9", Client: 7, Seq: 2})
	if got := s.Apply(put); got.Err != ErrStale {
		t.Fatalf("older seq got %+v, want %q", got, ErrStale)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New()
	s.Apply(Command{Op: OpPut, Key: "b", Value: "2", Client: 1, Seq: 1})
	s.Apply(Command{Op: OpPut, Key: "a", Value: "1", Client: 2, Seq: 5})
	snap := s.Snapshot()
	r := New()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.Snapshot(), snap) {
		t.Fatalf("snapshot not stable:\n%s\n%s", snap, r.Snapshot())
	}
	if got := r.Apply(Command{Op: OpPut, Key: "a", Value: "x", Client: 2, Seq: 5}); got != (Result{}) {
		t.Fatalf("session lost across snapshot: %+v", got)
	}
	if v, _ := r.Get("a"); v != "1" {
		t.Fatalf("duplicate applied after restore: a=%q", v)
	}
	if err := r.Restore(nil); err != nil || r.Len() != 0 {
		t.Fatalf("empty restore: len=%d err=%v", r.Len(), err)
	}
	if err := r.Restore([]byte("{")); err == nil {
		t.Fatal("bad snapshot accepted")
	}
}

func TestEncodeDecode(t *testing.T) {
	c := Command{Op: OpCAS, Key: "k", Old: "a", Value: "b", Client: 3, Seq: 4}
	got, err := Decode(c.Encode())
	if err != nil || got != c {
		t.Fatalf("got %+v err %v", got, err)
	}
	bad := []string{`{`, `{"op":"nope","key":"k"}`, `{"op":"put"}`, `{"op":"put","key":"k","client":1}`}
	for _, b := range bad {
		if _, err := Decode([]byte(b)); err == nil {
			t.Errorf("Decode(%s) accepted", b)
		}
	}
}
