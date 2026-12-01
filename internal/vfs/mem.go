package vfs

import (
	"bytes"
	"fmt"
	"io/fs"
	"sort"
)

// Mem is an in-memory FS that models what survives a power cut.
//
// Each file has the bytes a reader sees now and the bytes that were on the
// platter at the last Sync. The directory has the same split: a new name,
// a rename, or a remove only survives a crash after SyncDir. Crash rolls
// everything back to the durable view, optionally keeping a torn piece of
// the unsynced tail, which is how a partially completed write looks after
// power loss.
type Mem struct {
	dir     map[string]*inode
	durable map[string]*inode
	// Writes and Syncs count calls, for tests and traces.
	Writes, Syncs int
}

type inode struct {
	data   []byte
	synced []byte
}

var _ FS = (*Mem)(nil)

// NewMem returns an empty disk.
func NewMem() *Mem {
	return &Mem{dir: map[string]*inode{}, durable: map[string]*inode{}}
}

type memFile struct {
	m      *Mem
	ino    *inode
	closed bool
}

func (f *memFile) Write(p []byte) (int, error) {
	if f.closed {
		return 0, fmt.Errorf("vfs: write on closed file")
	}
	f.m.Writes++
	f.ino.data = append(f.ino.data, p...)
	return len(p), nil
}

func (f *memFile) Sync() error {
	if f.closed {
		return fmt.Errorf("vfs: sync on closed file")
	}
	f.m.Syncs++
	// Sharing the backing array is safe: writes only append past len, and
	// Truncate caps the slice so the next append reallocates.
	n := len(f.ino.data)
	f.ino.synced = f.ino.data[:n:n]
	return nil
}

func (f *memFile) Close() error {
	f.closed = true
	return nil
}

func notExist(op, name string) error {
	return &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
}

func (m *Mem) ReadFile(name string) ([]byte, error) {
	ino, ok := m.dir[name]
	if !ok {
		return nil, notExist("read", name)
	}
	return append([]byte(nil), ino.data...), nil
}

func (m *Mem) Create(name string) (File, error) {
	ino, ok := m.dir[name]
	if !ok {
		ino = &inode{}
		m.dir[name] = ino
	}
	ino.data = nil
	return &memFile{m: m, ino: ino}, nil
}

func (m *Mem) Append(name string) (File, error) {
	ino, ok := m.dir[name]
	if !ok {
		ino = &inode{}
		m.dir[name] = ino
	}
	return &memFile{m: m, ino: ino}, nil
}

func (m *Mem) Truncate(name string, size int64) error {
	ino, ok := m.dir[name]
	if !ok {
		return notExist("truncate", name)
	}
	if size < 0 || size > int64(len(ino.data)) {
		return fmt.Errorf("vfs: truncate %s to %d of %d", name, size, len(ino.data))
	}
	ino.data = ino.data[:size:size]
	return nil
}

func (m *Mem) Rename(oldname, newname string) error {
	ino, ok := m.dir[oldname]
	if !ok {
		return notExist("rename", oldname)
	}
	delete(m.dir, oldname)
	m.dir[newname] = ino
	return nil
}

func (m *Mem) Remove(name string) error {
	delete(m.dir, name)
	return nil
}

func (m *Mem) SyncDir() error {
	m.durable = make(map[string]*inode, len(m.dir))
	for name, ino := range m.dir {
		m.durable[name] = ino
	}
	return nil
}

// Rand is the randomness Crash needs. *math/rand/v2.Rand satisfies it.
type Rand interface {
	IntN(n int) int
}

// Crash drops every unsynced change. When torn is true, a file whose
// unsynced bytes extend its synced content keeps a random prefix of that
// tail, and the last kept byte may be flipped. It returns the number of
// bytes kept from unsynced tails.
func (m *Mem) Crash(rng Rand, torn bool) int {
	kept := 0
	dir := make(map[string]*inode, len(m.durable))
	for _, name := range m.names(m.durable) {
		ino := m.durable[name]
		data := append([]byte(nil), ino.synced...)
		if torn && rng != nil && bytes.HasPrefix(ino.data, ino.synced) && len(ino.data) > len(ino.synced) {
			tail := ino.data[len(ino.synced):]
			n := rng.IntN(len(tail) + 1)
			if n > 0 {
				data = append(data, tail[:n]...)
				kept += n
				if rng.IntN(2) == 0 {
					data[len(data)-1] ^= 0x5a
				}
			}
		}
		dir[name] = &inode{data: data, synced: append([]byte(nil), data...)}
	}
	m.dir = dir
	m.durable = make(map[string]*inode, len(dir))
	for name, ino := range dir {
		m.durable[name] = ino
	}
	return kept
}

// Size is the current length of a file, or -1 if it does not exist.
func (m *Mem) Size(name string) int {
	ino, ok := m.dir[name]
	if !ok {
		return -1
	}
	return len(ino.data)
}

func (m *Mem) names(d map[string]*inode) []string {
	out := make([]string, 0, len(d))
	for name := range d {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
