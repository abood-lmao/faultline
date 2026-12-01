package vfs

import (
	"math/rand/v2"
	"testing"
)

func write(t *testing.T, f File, s string) {
	t.Helper()
	if _, err := f.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
}

func TestMemCrashKeepsOnlySyncedData(t *testing.T) {
	m := NewMem()
	f, _ := m.Create("log")
	write(t, f, "abc")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	m.SyncDir()
	write(t, f, "def")
	m.Crash(nil, false)
	got, err := m.ReadFile("log")
	if err != nil || string(got) != "abc" {
		t.Fatalf("after crash %q %v", got, err)
	}
}

func TestMemNewFileNeedsDirSync(t *testing.T) {
	m := NewMem()
	f, _ := m.Create("a")
	write(t, f, "x")
	f.Sync()
	m.Crash(nil, false)
	if _, err := m.ReadFile("a"); !IsNotExist(err) {
		t.Fatalf("file survived without a directory sync: %v", err)
	}
}

func TestMemRenameIsAtomic(t *testing.T) {
	m := NewMem()
	f, _ := m.Create("snap")
	write(t, f, "old")
	f.Sync()
	m.SyncDir()
	g, _ := m.Create("snap.tmp")
	write(t, g, "new")
	g.Sync()
	if err := m.Rename("snap.tmp", "snap"); err != nil {
		t.Fatal(err)
	}
	m.Crash(nil, false)
	if got, _ := m.ReadFile("snap"); string(got) != "old" {
		t.Fatalf("rename survived without dir sync: %q", got)
	}
	g, _ = m.Create("snap.tmp")
	write(t, g, "new")
	g.Sync()
	m.Rename("snap.tmp", "snap")
	m.SyncDir()
	m.Crash(nil, false)
	if got, _ := m.ReadFile("snap"); string(got) != "new" {
		t.Fatalf("synced rename lost: %q", got)
	}
}

func TestMemTornTail(t *testing.T) {
	sawPartial := false
	for seed := uint64(0); seed < 50; seed++ {
		m := NewMem()
		f, _ := m.Create("log")
		write(t, f, "durable|")
		f.Sync()
		m.SyncDir()
		write(t, f, "0123456789")
		m.Crash(rand.New(rand.NewPCG(seed, 1)), true)
		got, _ := m.ReadFile("log")
		if len(got) < len("durable|") || string(got[:8]) != "durable|" {
			t.Fatalf("seed %d: synced prefix damaged: %q", seed, got)
		}
		if n := len(got) - 8; n > 0 && n < 10 {
			sawPartial = true
		}
	}
	if !sawPartial {
		t.Fatal("no seed produced a torn tail")
	}
}

func TestDir(t *testing.T) {
	d := Dir(t.TempDir())
	if err := d.MkdirAll(); err != nil {
		t.Fatal(err)
	}
	f, err := d.Create("a")
	if err != nil {
		t.Fatal(err)
	}
	write(t, f, "hello")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	g, _ := d.Append("a")
	write(t, g, " world")
	g.Close()
	if err := d.Truncate("a", 5); err != nil {
		t.Fatal(err)
	}
	if err := d.Rename("a", "b"); err != nil {
		t.Fatal(err)
	}
	if err := d.SyncDir(); err != nil {
		t.Fatal(err)
	}
	got, err := d.ReadFile("b")
	if err != nil || string(got) != "hello" {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := d.ReadFile("a"); !IsNotExist(err) {
		t.Fatalf("old name still present: %v", err)
	}
	if err := d.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if err := d.Remove("b"); err != nil {
		t.Fatalf("removing a missing file: %v", err)
	}
}
