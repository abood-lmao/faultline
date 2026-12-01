package wal

import (
	"testing"

	"github.com/abood-lmao/faultline/internal/vfs"
)

func FuzzDecode(f *testing.F) {
	f.Add([]byte{})
	m := vfs.NewMem()
	w, _, err := Open(m)
	if err != nil {
		f.Fatal(err)
	}
	if err := w.Append(nil, 0, nil); err != nil {
		f.Fatal(err)
	}
	_ = w.Close()
	raw, err := m.ReadFile(walName)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(raw)

	f.Fuzz(func(t *testing.T, data []byte) {
		recs, good := Decode(data)
		if good < 0 || good > len(data) {
			t.Fatalf("good=%d len=%d", good, len(data))
		}
		recs2, good2 := Decode(data[:good])
		if good2 != good || len(recs2) != len(recs) {
			t.Fatalf("prefix redecode good %d/%d recs %d/%d", good2, good, len(recs2), len(recs))
		}
	})
}

func FuzzOpenRawFiles(f *testing.F) {
	f.Add([]byte{}, []byte{})
	f.Fuzz(func(t *testing.T, snap, log []byte) {
		m := vfs.NewMem()
		if len(snap) > 0 {
			f, err := m.Create(snapName)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(snap); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if err := m.SyncDir(); err != nil {
				t.Fatal(err)
			}
		}
		if len(log) > 0 {
			f, err := m.Create(walName)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(log); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if err := m.SyncDir(); err != nil {
				t.Fatal(err)
			}
		}
		w, _, err := Open(m)
		if err != nil {
			return
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
