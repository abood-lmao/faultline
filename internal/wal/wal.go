// Package wal stores Raft state durably: an append-only log of checksummed
// records plus a snapshot file that is replaced atomically.
//
// Record layout, little endian:
//
//	length u32 | crc32c u32 | type u8 | payload (length bytes)
//
// The checksum covers the type byte and the payload. A record that is cut
// short or fails its checksum marks the end of the log. Only unsynced
// writes can be damaged that way, and nothing unsynced was ever
// acknowledged, so Open truncates the file there and carries on.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
)

const (
	walName  = "wal"
	walTmp   = "wal.tmp"
	snapName = "snap"
	snapTmp  = "snap.tmp"

	headerSize = 9
	// MaxRecord bounds one record so a corrupt length cannot make Open
	// allocate gigabytes.
	MaxRecord = 64 << 20
)

const (
	recState    byte = 1
	recEntry    byte = 2
	recTruncate byte = 3
	recSnap     byte = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// State is what Open recovered.
type State struct {
	HardState raft.HardState
	Snapshot  raft.Snapshot
	Entries   []raft.Entry
	// TornBytes is how much of the log tail was discarded as incomplete.
	TornBytes int64
}

// WAL is not safe for concurrent use.
type WAL struct {
	fs   vfs.FS
	f    vfs.File
	size int64
	buf  []byte
}

// Open recovers state from fsys, creating an empty log if there is none.
func Open(fsys vfs.FS) (*WAL, State, error) {
	var st State
	if err := fsys.Remove(snapTmp); err != nil {
		return nil, st, err
	}
	if err := fsys.Remove(walTmp); err != nil {
		return nil, st, err
	}
	snap, err := readSnapshot(fsys)
	if err != nil {
		return nil, st, err
	}
	data, err := fsys.ReadFile(walName)
	if err != nil && !vfs.IsNotExist(err) {
		return nil, st, fmt.Errorf("wal: %w", err)
	}
	created := vfs.IsNotExist(err)

	recs, good := Decode(data)
	rl := replayLog{}
	for _, r := range recs {
		if err := rl.apply(r, &st.HardState); err != nil {
			return nil, st, err
		}
	}
	rl.snapshot(snap.Index, snap.Term)
	st.Snapshot = snap
	st.Entries = rl.ents
	st.TornBytes = int64(len(data) - good)

	if st.TornBytes > 0 {
		if err := fsys.Truncate(walName, int64(good)); err != nil {
			return nil, st, fmt.Errorf("wal: drop torn tail: %w", err)
		}
	}
	f, err := fsys.Append(walName)
	if err != nil {
		return nil, st, fmt.Errorf("wal: %w", err)
	}
	if created || st.TornBytes > 0 {
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, st, fmt.Errorf("wal: %w", err)
		}
		if err := fsys.SyncDir(); err != nil {
			f.Close()
			return nil, st, fmt.Errorf("wal: %w", err)
		}
	}
	return &WAL{fs: fsys, f: f, size: int64(good)}, st, nil
}

// Append writes records without syncing. Entries replace any existing
// entries at the same or later index.
func (w *WAL) Append(hs *raft.HardState, truncFrom uint64, ents []raft.Entry) error {
	w.buf = w.buf[:0]
	if truncFrom > 0 {
		w.buf = appendRecord(w.buf, recTruncate, u64s(nil, truncFrom))
	}
	for _, e := range ents {
		w.buf = appendRecord(w.buf, recEntry, encodeEntry(e))
	}
	if hs != nil {
		w.buf = appendRecord(w.buf, recState, u64s(nil, hs.Term, uint64(hs.Vote), hs.Commit))
	}
	if len(w.buf) == 0 {
		return nil
	}
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	if err != nil {
		return fmt.Errorf("wal: append: %w", err)
	}
	return nil
}

// Sync makes every Append durable.
func (w *WAL) Sync() error {
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	return nil
}

// SaveSnapshot durably replaces the snapshot file and records it in the log.
// Entries at or below the snapshot index are dropped on the next Open; if
// the log disagrees with the snapshot about the term at that index, every
// entry is dropped, which is what installing a leader's snapshot means.
func (w *WAL) SaveSnapshot(s raft.Snapshot) error {
	body := u64s(nil, s.Index, s.Term)
	body = append(body, s.Data...)
	file := binary.LittleEndian.AppendUint32(nil, crc32.Checksum(body, castagnoli))
	file = append(file, body...)
	if err := writeAtomic(w.fs, snapTmp, snapName, file); err != nil {
		return err
	}
	w.buf = appendRecord(w.buf[:0], recSnap, u64s(nil, s.Index, s.Term))
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	if err != nil {
		return fmt.Errorf("wal: append snapshot marker: %w", err)
	}
	return w.Sync()
}

// Rewrite replaces the log with a compact one holding only hs, the snapshot
// position, and ents. The swap is a rename, so a crash leaves either the old
// log or the new one.
func (w *WAL) Rewrite(hs raft.HardState, snapIndex, snapTerm uint64, ents []raft.Entry) error {
	buf := appendRecord(nil, recSnap, u64s(nil, snapIndex, snapTerm))
	for _, e := range ents {
		buf = appendRecord(buf, recEntry, encodeEntry(e))
	}
	buf = appendRecord(buf, recState, u64s(nil, hs.Term, uint64(hs.Vote), hs.Commit))
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("wal: close for rewrite: %w", err)
	}
	if err := writeAtomic(w.fs, walTmp, walName, buf); err != nil {
		return err
	}
	f, err := w.fs.Append(walName)
	if err != nil {
		return fmt.Errorf("wal: reopen: %w", err)
	}
	w.f = f
	w.size = int64(len(buf))
	return nil
}

// Size is the current log length in bytes.
func (w *WAL) Size() int64 { return w.size }

// Close releases the file. It does not sync.
func (w *WAL) Close() error {
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("wal: close: %w", err)
	}
	return nil
}

func writeAtomic(fsys vfs.FS, tmp, name string, data []byte) error {
	f, err := fsys.Create(tmp)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("wal: write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("wal: sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("wal: close %s: %w", tmp, err)
	}
	if err := fsys.Rename(tmp, name); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if err := fsys.SyncDir(); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	return nil
}

// ErrSnapshotCorrupt means the snapshot file failed its checksum. The file
// is only ever replaced by a synced rename, so this is media damage rather
// than a torn write, and recovery stops instead of guessing.
var ErrSnapshotCorrupt = errors.New("wal: snapshot checksum mismatch")

func readSnapshot(fsys vfs.FS) (raft.Snapshot, error) {
	b, err := fsys.ReadFile(snapName)
	if vfs.IsNotExist(err) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("wal: %w", err)
	}
	if len(b) < 4+16 {
		return raft.Snapshot{}, ErrSnapshotCorrupt
	}
	body := b[4:]
	if binary.LittleEndian.Uint32(b) != crc32.Checksum(body, castagnoli) {
		return raft.Snapshot{}, ErrSnapshotCorrupt
	}
	s := raft.Snapshot{
		Index: binary.LittleEndian.Uint64(body),
		Term:  binary.LittleEndian.Uint64(body[8:]),
	}
	if len(body) > 16 {
		s.Data = append([]byte(nil), body[16:]...)
	}
	return s, nil
}

// Record is one decoded log record.
type Record struct {
	Type    byte
	Payload []byte
}

// Decode parses records from the start of b and stops at the first one that
// is truncated or fails its checksum. good is the length of the valid prefix.
func Decode(b []byte) (recs []Record, good int) {
	off := 0
	for len(b)-off >= headerSize {
		n := binary.LittleEndian.Uint32(b[off:])
		sum := binary.LittleEndian.Uint32(b[off+4:])
		if n > MaxRecord || int64(len(b)-off-headerSize) < int64(n) {
			break
		}
		body := b[off+8 : off+headerSize+int(n)]
		if crc32.Checksum(body, castagnoli) != sum || !validRecord(body[0], body[1:]) {
			break
		}
		recs = append(recs, Record{Type: body[0], Payload: body[1:]})
		off += headerSize + int(n)
	}
	return recs, off
}

func validRecord(typ byte, p []byte) bool {
	switch typ {
	case recState:
		return len(p) == 24
	case recEntry:
		return len(p) >= 17 && (p[16] == byte(raft.EntryNop) || p[16] == byte(raft.EntryCommand))
	case recTruncate:
		return len(p) == 8
	case recSnap:
		return len(p) == 16
	default:
		return false
	}
}

func appendRecord(buf []byte, typ byte, payload []byte) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	crc := crc32.Update(0, castagnoli, []byte{typ})
	crc = crc32.Update(crc, castagnoli, payload)
	buf = binary.LittleEndian.AppendUint32(buf, crc)
	buf = append(buf, typ)
	return append(buf, payload...)
}

func encodeEntry(e raft.Entry) []byte {
	p := u64s(make([]byte, 0, 17+len(e.Data)), e.Term, e.Index)
	p = append(p, byte(e.Type))
	return append(p, e.Data...)
}

func u64s(buf []byte, vs ...uint64) []byte {
	for _, v := range vs {
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	return buf
}

// replayLog rebuilds the entry list the same way raft's in-memory log
// evolves: appends overwrite a conflicting suffix, a snapshot either
// compacts a matching prefix or replaces the whole log.
type replayLog struct {
	snapIndex, snapTerm uint64
	ents                []raft.Entry
}

func (l *replayLog) last() uint64 { return l.snapIndex + uint64(len(l.ents)) }

func (l *replayLog) term(i uint64) (uint64, bool) {
	if i == l.snapIndex {
		return l.snapTerm, true
	}
	if i < l.snapIndex || i > l.last() {
		return 0, false
	}
	return l.ents[i-l.snapIndex-1].Term, true
}

func (l *replayLog) truncate(from uint64) {
	if from <= l.snapIndex {
		l.ents = nil
		return
	}
	if from <= l.last() {
		l.ents = l.ents[:from-l.snapIndex-1]
	}
}

func (l *replayLog) snapshot(index, term uint64) {
	if index <= l.snapIndex {
		return
	}
	if t, ok := l.term(index); ok && t == term {
		l.ents = append([]raft.Entry(nil), l.ents[index-l.snapIndex:]...)
	} else {
		l.ents = nil
	}
	l.snapIndex, l.snapTerm = index, term
}

func (l *replayLog) apply(r Record, hs *raft.HardState) error {
	p := r.Payload
	le := binary.LittleEndian
	switch r.Type {
	case recState:
		*hs = raft.HardState{Term: le.Uint64(p), Vote: raft.ID(le.Uint64(p[8:])), Commit: le.Uint64(p[16:])}
	case recEntry:
		e := raft.Entry{Term: le.Uint64(p), Index: le.Uint64(p[8:]), Type: raft.EntryType(p[16])}
		if len(p) > 17 {
			e.Data = append([]byte(nil), p[17:]...)
		}
		if e.Index <= l.snapIndex {
			return nil
		}
		if e.Index > l.last()+1 {
			return fmt.Errorf("wal: entry %d follows %d", e.Index, l.last())
		}
		l.truncate(e.Index)
		if n := len(l.ents); n > 0 && l.ents[n-1].Term > e.Term {
			return fmt.Errorf("wal: entry %d term %d after term %d", e.Index, e.Term, l.ents[n-1].Term)
		}
		l.ents = append(l.ents, e)
	case recTruncate:
		l.truncate(le.Uint64(p))
	case recSnap:
		l.snapshot(le.Uint64(p), le.Uint64(p[8:]))
	}
	return nil
}
