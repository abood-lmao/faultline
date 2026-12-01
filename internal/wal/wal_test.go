package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
)

func ent(index, term uint64, data string) raft.Entry {
	e := raft.Entry{Index: index, Term: term, Type: raft.EntryCommand}
	if data != "" {
		e.Data = []byte(data)
	}
	return e
}

func mustOpen(t *testing.T, fsys vfs.FS) (*WAL, State) {
	t.Helper()
	w, st, err := Open(fsys)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return w, st
}

func mustAppend(t *testing.T, w *WAL, hs *raft.HardState, trunc uint64, ents ...raft.Entry) {
	t.Helper()
	if err := w.Append(hs, trunc, ents); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestRoundTrip(t *testing.T) {
	m := vfs.NewMem()
	w, st := mustOpen(t, m)
	if len(st.Entries) != 0 || st.HardState != (raft.HardState{}) {
		t.Fatalf("fresh state %+v", st)
	}
	hs := raft.HardState{Term: 3, Vote: 2, Commit: 1}
	mustAppend(t, w, &hs, 0, ent(1, 1, "a"), ent(2, 3, ""))
	w.Close()
	m.Crash(nil, false)
	_, st = mustOpen(t, m)
	want := []raft.Entry{ent(1, 1, "a"), ent(2, 3, "")}
	if st.HardState != hs || !reflect.DeepEqual(st.Entries, want) {
		t.Fatalf("got %+v %+v", st.HardState, st.Entries)
	}
}

func TestOverwriteConflictingSuffix(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, nil, 0, ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 1, "c"))
	mustAppend(t, w, nil, 2, ent(2, 2, "B"))
	mustAppend(t, w, nil, 0, ent(3, 2, "C"))
	_, st := mustOpen(t, m)
	want := []raft.Entry{ent(1, 1, "a"), ent(2, 2, "B"), ent(3, 2, "C")}
	if !reflect.DeepEqual(st.Entries, want) {
		t.Fatalf("got %+v", st.Entries)
	}
}

func TestUnsyncedWritesAreLost(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, &raft.HardState{Term: 1}, 0, ent(1, 1, "kept"))
	if err := w.Append(&raft.HardState{Term: 2, Vote: 3}, 0, []raft.Entry{ent(2, 2, "lost")}); err != nil {
		t.Fatal(err)
	}
	m.Crash(nil, false)
	_, st := mustOpen(t, m)
	if len(st.Entries) != 1 || st.HardState.Term != 1 {
		t.Fatalf("unsynced data survived: %+v %+v", st.HardState, st.Entries)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	torn := 0
	for seed := uint64(0); seed < 64; seed++ {
		m := vfs.NewMem()
		w, _ := mustOpen(t, m)
		mustAppend(t, w, &raft.HardState{Term: 1, Commit: 1}, 0, ent(1, 1, "durable"))
		w.Append(nil, 0, []raft.Entry{ent(2, 1, "half-written entry with some length")})
		m.Crash(rand.New(rand.NewPCG(seed, 2)), true)
		w, st := mustOpen(t, m)
		if st.TornBytes > 0 {
			torn++
		}
		if len(st.Entries) < 1 || string(st.Entries[0].Data) != "durable" {
			t.Fatalf("seed %d: synced entry lost: %+v", seed, st.Entries)
		}
		// The log must stay appendable after recovery: new records cannot
		// land behind leftover garbage.
		mustAppend(t, w, nil, 0, ent(uint64(len(st.Entries)+1), 1, "next"))
		_, again := mustOpen(t, m)
		if again.TornBytes != 0 || string(again.Entries[len(again.Entries)-1].Data) != "next" {
			t.Fatalf("seed %d: append after recovery lost: %+v torn=%d", seed, again.Entries, again.TornBytes)
		}
	}
	if torn == 0 {
		t.Fatal("no seed produced a torn record")
	}
}

func TestChecksumMismatchEndsLog(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, nil, 0, ent(1, 1, "a"))
	mustAppend(t, w, nil, 0, ent(2, 1, "b"))
	data, _ := m.ReadFile(walName)
	data[len(data)-1] ^= 1
	f, _ := m.Create(walName)
	f.Write(data)
	f.Sync()
	_, st := mustOpen(t, m)
	if len(st.Entries) != 1 || st.TornBytes == 0 {
		t.Fatalf("entries=%+v torn=%d", st.Entries, st.TornBytes)
	}
}

func TestSnapshotCompactsMatchingPrefix(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, &raft.HardState{Term: 2, Commit: 3}, 0, ent(1, 1, "a"), ent(2, 2, "b"), ent(3, 2, "c"), ent(4, 2, "d"))
	if err := w.SaveSnapshot(raft.Snapshot{Index: 3, Term: 2, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	m.Crash(nil, false)
	_, st := mustOpen(t, m)
	if st.Snapshot.Index != 3 || string(st.Snapshot.Data) != "state" {
		t.Fatalf("snapshot %+v", st.Snapshot)
	}
	if !reflect.DeepEqual(st.Entries, []raft.Entry{ent(4, 2, "d")}) {
		t.Fatalf("entries %+v", st.Entries)
	}
}

func TestInstalledSnapshotReplacesConflictingLog(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, nil, 0, ent(1, 1, "a"), ent(2, 1, "x"), ent(3, 1, "y"), ent(4, 1, "z"))
	// The leader's snapshot says index 3 is term 2, so local entries 2-4
	// are from a deposed leader and must not survive behind the snapshot.
	if err := w.SaveSnapshot(raft.Snapshot{Index: 3, Term: 2}); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, nil, 0, ent(4, 2, "new"))
	_, st := mustOpen(t, m)
	if !reflect.DeepEqual(st.Entries, []raft.Entry{ent(4, 2, "new")}) {
		t.Fatalf("entries %+v", st.Entries)
	}
}

func TestSnapshotFileWithoutMarker(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	mustAppend(t, w, nil, 0, ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 1, "c"))
	// Crash after the snapshot rename but before the log marker was written.
	body := u64s(nil, 2, 1)
	file := append(crcPrefix(body), body...)
	if err := writeAtomic(m, snapTmp, snapName, file); err != nil {
		t.Fatal(err)
	}
	m.Crash(nil, false)
	_, st := mustOpen(t, m)
	if st.Snapshot.Index != 2 || !reflect.DeepEqual(st.Entries, []raft.Entry{ent(3, 1, "c")}) {
		t.Fatalf("snap=%+v entries=%+v", st.Snapshot, st.Entries)
	}
}

func TestCorruptSnapshotIsAnError(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	if err := w.SaveSnapshot(raft.Snapshot{Index: 1, Term: 1, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	data, _ := m.ReadFile(snapName)
	data[len(data)-1] ^= 0xff
	f, _ := m.Create(snapName)
	f.Write(data)
	if _, _, err := Open(m); !errors.Is(err, ErrSnapshotCorrupt) {
		t.Fatalf("err=%v", err)
	}
}

func TestRewrite(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m)
	for i := uint64(1); i <= 50; i++ {
		mustAppend(t, w, &raft.HardState{Term: 1, Commit: i}, 0, ent(i, 1, "payload"))
	}
	if err := w.SaveSnapshot(raft.Snapshot{Index: 45, Term: 1, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	before := w.Size()
	var rest []raft.Entry
	for i := uint64(46); i <= 50; i++ {
		rest = append(rest, ent(i, 1, "payload"))
	}
	hs := raft.HardState{Term: 1, Commit: 50}
	if err := w.Rewrite(hs, 45, 1, rest); err != nil {
		t.Fatal(err)
	}
	if w.Size() >= before {
		t.Fatalf("size %d not below %d", w.Size(), before)
	}
	mustAppend(t, w, nil, 0, ent(51, 1, "after"))
	m.Crash(nil, false)
	_, st := mustOpen(t, m)
	if st.HardState != hs || len(st.Entries) != 6 || st.Entries[0].Index != 46 || string(st.Entries[5].Data) != "after" {
		t.Fatalf("hs=%+v entries=%+v", st.HardState, st.Entries)
	}
}

func TestDirectory(t *testing.T) {
	d := vfs.Dir(t.TempDir())
	w, _ := mustOpen(t, d)
	mustAppend(t, w, &raft.HardState{Term: 4, Vote: 1, Commit: 2}, 0, ent(1, 4, "a"), ent(2, 4, "b"))
	if err := w.SaveSnapshot(raft.Snapshot{Index: 1, Term: 4, Data: []byte("snap")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Rewrite(raft.HardState{Term: 4, Vote: 1, Commit: 2}, 1, 4, []raft.Entry{ent(2, 4, "b")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, st := mustOpen(t, d)
	defer w.Close()
	if st.Snapshot.Index != 1 || len(st.Entries) != 1 || st.HardState.Vote != 1 {
		t.Fatalf("%+v", st)
	}
}

func crcPrefix(body []byte) []byte {
	return binary.LittleEndian.AppendUint32(nil, crc32.Checksum(body, castagnoli))
}

func FuzzOpen(f *testing.F) {
	var seed []byte
	seed = appendRecord(seed, recEntry, encodeEntry(ent(1, 1, "a")))
	seed = appendRecord(seed, recState, u64s(nil, 1, 1, 1))
	seed = appendRecord(seed, recSnap, u64s(nil, 1, 1))
	f.Add(seed)
	f.Add(seed[:len(seed)-3])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		m := vfs.NewMem()
		file, _ := m.Create(walName)
		file.Write(data)
		file.Sync()
		m.SyncDir()
		w, st, err := Open(m)
		if err != nil {
			return
		}
		for i, e := range st.Entries {
			if e.Index != st.Snapshot.Index+uint64(i)+1 {
				t.Fatalf("entries not contiguous: %+v", st.Entries)
			}
		}
		if _, err := raft.New(raft.Config{
			ID: 1, ElectionTick: 10, HeartbeatTick: 1, Rand: rand.New(rand.NewPCG(1, 1)),
			Term: st.HardState.Term, Commit: st.HardState.Commit, Log: st.Entries, Snapshot: st.Snapshot,
		}); err != nil {
			t.Fatalf("recovered state rejected by raft: %v", err)
		}
		mustAppend(t, w, nil, 0, ent(st.Snapshot.Index+uint64(len(st.Entries))+1, 1<<62, "x"))
	})
}

func FuzzDecodeRoundTrip(f *testing.F) {
	f.Add(uint64(1), uint64(1), []byte("v"), true)
	f.Fuzz(func(t *testing.T, term, index uint64, data []byte, nop bool) {
		e := raft.Entry{Term: term, Index: index, Type: raft.EntryCommand, Data: data}
		if nop {
			e.Type = raft.EntryNop
		}
		if len(e.Data) == 0 {
			e.Data = nil
		}
		buf := appendRecord(nil, recEntry, encodeEntry(e))
		recs, good := Decode(buf)
		if good != len(buf) || len(recs) != 1 {
			t.Fatalf("good=%d len=%d recs=%d", good, len(buf), len(recs))
		}
		var hs raft.HardState
		var l replayLog
		l.snapIndex = index - 1
		if index == 0 {
			return
		}
		if err := l.apply(recs[0], &hs); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(l.ents, []raft.Entry{e}) {
			t.Fatalf("got %+v want %+v", l.ents, e)
		}
		for cut := 0; cut < len(buf); cut++ {
			if recs, good := Decode(buf[:cut]); len(recs) != 0 || good != 0 {
				t.Fatalf("prefix %d decoded %d records", cut, len(recs))
			}
		}
		flipped := bytes.Clone(buf)
		flipped[len(flipped)-1] ^= 0x80
		if recs, _ := Decode(flipped); len(recs) != 0 {
			t.Fatal("bit flip not detected")
		}
	})
}
