// Package kv is the replicated state machine: a string map with client
// sessions so a retried write is applied once.
package kv

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Op names one operation.
type Op string

const (
	OpGet    Op = "get"
	OpPut    Op = "put"
	OpDelete Op = "delete"
	OpCAS    Op = "cas"
)

// Command is one client request. Client and Seq identify it across retries:
// a client numbers its writes 1, 2, 3, ... and has at most one outstanding.
type Command struct {
	Op     Op     `json:"op"`
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Old    string `json:"old,omitempty"`
	Client uint64 `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
}

// Result is what an operation returned.
//
// Get: Found and Value. Put: nothing. Delete: Found says the key existed.
// CAS: OK says the swap happened; it requires the key to exist with value Old.
type Result struct {
	Value string `json:"value,omitempty"`
	Found bool   `json:"found,omitempty"`
	OK    bool   `json:"ok,omitempty"`
	Err   string `json:"err,omitempty"`
}

// ErrStale is the error text for a sequence number older than the session's
// latest. The client already received the answer for that request.
const ErrStale = "stale sequence number"

// Validate checks a command before it is proposed.
func (c Command) Validate() error {
	switch c.Op {
	case OpGet, OpPut, OpDelete, OpCAS:
	default:
		return fmt.Errorf("kv: unknown op %q", c.Op)
	}
	if c.Key == "" {
		return errors.New("kv: empty key")
	}
	if c.Op != OpGet && c.Client != 0 && c.Seq == 0 {
		return errors.New("kv: session write needs a sequence number")
	}
	return nil
}

// Encode is the log entry payload for a command.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(fmt.Sprintf("kv: encode command: %v", err))
	}
	return b
}

// Decode parses a log entry payload.
func Decode(data []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return Command{}, fmt.Errorf("kv: decode command: %w", err)
	}
	if err := c.Validate(); err != nil {
		return Command{}, err
	}
	return c, nil
}

type session struct {
	Seq    uint64 `json:"seq"`
	Result Result `json:"result"`
}

// Store is deterministic: the same commands in the same order always give
// the same state and results. It is not safe for concurrent use.
type Store struct {
	data     map[string]string
	sessions map[uint64]session
}

// New returns an empty store.
func New() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply runs one committed command.
func (s *Store) Apply(c Command) Result {
	if c.Client != 0 && c.Op != OpGet {
		sess, ok := s.sessions[c.Client]
		if ok && c.Seq == sess.Seq {
			return sess.Result
		}
		if ok && c.Seq < sess.Seq {
			return Result{Err: ErrStale}
		}
	}
	res := s.apply(c)
	if c.Client != 0 && c.Op != OpGet {
		s.sessions[c.Client] = session{Seq: c.Seq, Result: res}
	}
	return res
}

func (s *Store) apply(c Command) Result {
	switch c.Op {
	case OpGet:
		v, ok := s.data[c.Key]
		return Result{Value: v, Found: ok}
	case OpPut:
		s.data[c.Key] = c.Value
		return Result{}
	case OpDelete:
		_, ok := s.data[c.Key]
		delete(s.data, c.Key)
		return Result{Found: ok}
	case OpCAS:
		v, ok := s.data[c.Key]
		if !ok || v != c.Old {
			return Result{Value: v, Found: ok}
		}
		s.data[c.Key] = c.Value
		return Result{OK: true, Found: true, Value: c.Value}
	default:
		return Result{Err: fmt.Sprintf("unknown op %q", c.Op)}
	}
}

// Get reads a key without going through the log. Callers use it only after
// a ReadIndex has confirmed that the store is current enough.
func (s *Store) Get(key string) (string, bool) {
	v, ok := s.data[key]
	return v, ok
}

// Len is the number of keys.
func (s *Store) Len() int { return len(s.data) }

type snapshot struct {
	Data     map[string]string  `json:"data"`
	Sessions map[uint64]session `json:"sessions"`
}

// Snapshot serializes the store. encoding/json sorts map keys, so equal
// stores give equal bytes.
func (s *Store) Snapshot() []byte {
	b, err := json.Marshal(snapshot{Data: s.data, Sessions: s.sessions})
	if err != nil {
		panic(fmt.Sprintf("kv: encode snapshot: %v", err))
	}
	return b
}

// Restore replaces the store with a snapshot. Empty data is an empty store.
func (s *Store) Restore(data []byte) error {
	if len(data) == 0 {
		s.data = map[string]string{}
		s.sessions = map[uint64]session{}
		return nil
	}
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("kv: decode snapshot: %w", err)
	}
	if snap.Data == nil {
		snap.Data = map[string]string{}
	}
	if snap.Sessions == nil {
		snap.Sessions = map[uint64]session{}
	}
	s.data = snap.Data
	s.sessions = snap.Sessions
	return nil
}
