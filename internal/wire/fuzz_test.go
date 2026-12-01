package wire

import (
	"bytes"
	"io"
	"reflect"
	"testing"

	"github.com/abood-lmao/faultline/internal/raft"
)

func FuzzDecodeMessage(f *testing.F) {
	m := raft.Message{
		Type: raft.MsgApp, From: 1, To: 2, Term: 3,
		Index: 1, LogTerm: 1, Commit: 1,
		Entries:  []raft.Entry{{Term: 2, Index: 2, Type: raft.EntryCommand, Data: []byte("k")}},
		Snapshot: &raft.Snapshot{Index: 1, Term: 1, Data: []byte("s")},
	}
	b, err := EncodeMessage(m)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Add([]byte{})
	f.Add([]byte{0xff, 0x00, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := DecodeMessage(data)
		if err != nil {
			return
		}
		again, err := EncodeMessage(got)
		if err != nil {
			t.Fatal(err)
		}
		got2, err := DecodeMessage(again)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, got2) {
			t.Fatalf("round trip\n%+v\n%+v", got, got2)
		}
	})
}

func FuzzReadFrame(f *testing.F) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, KindRaft, []byte{1, 2, 3}); err != nil {
		f.Fatal(err)
	}
	f.Add(buf.Bytes())
	f.Add([]byte("not a frame"))
	f.Fuzz(func(t *testing.T, data []byte) {
		kind, payload, err := ReadFrame(bytes.NewReader(data))
		if err != nil {
			return
		}
		var out bytes.Buffer
		if err := WriteFrame(&out, kind, payload); err != nil {
			t.Fatal(err)
		}
		kind2, payload2, err := ReadFrame(&out)
		if err != nil {
			t.Fatal(err)
		}
		if kind2 != kind || !bytes.Equal(payload, payload2) {
			t.Fatalf("frame round trip kind %d/%d", kind, kind2)
		}
		if _, err := io.ReadAll(&out); err != nil {
			t.Fatal(err)
		}
	})
}
