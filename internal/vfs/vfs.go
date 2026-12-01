// Package vfs is the small filesystem surface the write-ahead log needs.
// The real implementation is a directory on disk; the simulator supplies one
// where unsynced data disappears on a crash.
package vfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// File is an append-only handle.
type File interface {
	Write(p []byte) (int, error)
	// Sync makes everything written so far durable.
	Sync() error
	Close() error
}

// FS is a flat directory. Names have no separators.
//
// Directory changes (Create of a new name, Rename, Remove) are durable only
// after SyncDir, which mirrors fsync on a POSIX directory.
type FS interface {
	// ReadFile returns an error matching fs.ErrNotExist for a missing file.
	ReadFile(name string) ([]byte, error)
	// Create opens name for appending after truncating it.
	Create(name string) (File, error)
	// Append opens name for appending, creating it if needed.
	Append(name string) (File, error)
	Truncate(name string, size int64) error
	Rename(oldname, newname string) error
	Remove(name string) error
	SyncDir() error
}

// Dir is an FS rooted at a directory on the local disk.
type Dir string

var _ FS = Dir("")

// MkdirAll creates the directory if needed.
func (d Dir) MkdirAll() error {
	if err := os.MkdirAll(string(d), 0o755); err != nil {
		return fmt.Errorf("vfs: create %s: %w", d, err)
	}
	return nil
}

func (d Dir) path(name string) string { return filepath.Join(string(d), name) }

func (d Dir) ReadFile(name string) ([]byte, error) {
	b, err := os.ReadFile(d.path(name))
	if err != nil {
		return nil, fmt.Errorf("vfs: read %s: %w", name, err)
	}
	return b, nil
}

func (d Dir) Create(name string) (File, error) {
	f, err := os.OpenFile(d.path(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("vfs: create %s: %w", name, err)
	}
	return f, nil
}

func (d Dir) Append(name string) (File, error) {
	f, err := os.OpenFile(d.path(name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("vfs: open %s: %w", name, err)
	}
	return f, nil
}

func (d Dir) Truncate(name string, size int64) error {
	if err := os.Truncate(d.path(name), size); err != nil {
		return fmt.Errorf("vfs: truncate %s: %w", name, err)
	}
	return nil
}

func (d Dir) Rename(oldname, newname string) error {
	if err := os.Rename(d.path(oldname), d.path(newname)); err != nil {
		return fmt.Errorf("vfs: rename %s: %w", oldname, err)
	}
	return nil
}

func (d Dir) Remove(name string) error {
	err := os.Remove(d.path(name))
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("vfs: remove %s: %w", name, err)
	}
	return nil
}

// SyncDir fsyncs the directory so renames and new files survive power loss.
// Windows cannot open a directory for syncing; NTFS journals metadata, so
// the call is a no-op there.
func (d Dir) SyncDir() error {
	return syncDir(string(d))
}

// IsNotExist reports whether err means the file is missing.
func IsNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist)
}
