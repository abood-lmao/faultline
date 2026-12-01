package wire

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/abood-lmao/faultline/internal/raft"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	payload := []byte("hello")
	if err := WriteFrame(&buf, KindCall, payload); err != nil {
		t.Fatal(err)
	}
	kind, got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if kind != KindCall || !bytes.Equal(got, payload) {
		t.Fatalf("kind=%d payload=%q", kind, got)
	}
	if _, _, err := ReadFrame(&buf); !errors.Is(err, io.EOF) {
		t.Fatalf("err=%v", err)
	}
}

func TestFrameRejectsCorruption(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, KindRaft, []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	raw[len(raw)-1] ^= 0xff
	if _, _, err := ReadFrame(bytes.NewReader(raw)); !errors.Is(err, ErrFrame) {
		t.Fatalf("err=%v", err)
	}
	raw = append([]byte(nil), buf.Bytes()...)
	raw[0] = 'X'
	if _, _, err := ReadFrame(bytes.NewReader(raw)); !errors.Is(err, ErrFrame) {
		t.Fatalf("magic err=%v", err)
	}
	short := buf.Bytes()[:8]
	if _, _, err := ReadFrame(bytes.NewReader(short)); err == nil {
		t.Fatal("short header accepted")
	}
}

func TestMessageRoundTrip(t *testing.T) {
	m := raft.Message{
		Type: raft.MsgApp, From: 1, To: 2, Term: 4,
		LogTerm: 3, Index: 7, Commit: 6, Context: 9,
		Entries: []raft.Entry{
			{Term: 3, Index: 8, Type: raft.EntryCommand, Data: []byte("a")},
			{Term: 4, Index: 9, Type: raft.EntryNop},
		},
	}
	b, err := EncodeMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(m, got) {
		t.Fatalf("got %+v", got)
	}

	snap := m
	snap.Type = raft.MsgSnap
	snap.Entries = nil
	snap.Snapshot = &raft.Snapshot{Index: 5, Term: 2, Data: []byte("state")}
	b, err = EncodeMessage(snap)
	if err != nil {
		t.Fatal(err)
	}
	got, err = DecodeMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(snap, got) {
		t.Fatalf("snap got %+v", got)
	}
}

func TestCallReplyRoundTrip(t *testing.T) {
	c := Call{Op: OpCAS, Key: "k", Value: "new", Old: "old", Client: 7, Seq: 3}
	got, err := DecodeCall(EncodeCall(c))
	if err != nil || !reflect.DeepEqual(c, got) {
		t.Fatalf("call %+v err=%v", got, err)
	}
	r := Reply{
		Code: CodeStatus, Lead: 2, ID: 1, Role: "leader",
		Term: 4, Commit: 10, Applied: 10, LastIndex: 11, SnapIndex: 8,
	}
	gr, err := DecodeReply(EncodeReply(r))
	if err != nil || !reflect.DeepEqual(r, gr) {
		t.Fatalf("reply %+v err=%v", gr, err)
	}
}

func TestDecodeRejectsTruncation(t *testing.T) {
	m := raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 1}
	b, err := EncodeMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMessage(b[:10]); err == nil {
		t.Fatal("truncated message accepted")
	}
	if _, err := DecodeCall([]byte{OpGet}); err == nil {
		t.Fatal("truncated call accepted")
	}
	if _, err := DecodeReply([]byte{CodeOK}); err == nil {
		t.Fatal("truncated reply accepted")
	}
}
