// Package node runs one replica: the Raft state machine, its write-ahead
// log, and the key-value store, glued together in the order Raft requires.
//
// A Node has no goroutines and no clock. The simulator drives it from a
// single-threaded event loop; the server drives it from one goroutine.
package node

import (
	"errors"
	"fmt"
	"slices"

	"github.com/abood-lmao/faultline/internal/kv"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
	"github.com/abood-lmao/faultline/internal/wal"
)

// Bugs adds node-level canaries to the Raft ones.
type Bugs struct {
	raft.Bugs
	// ApplyBeforeSync sends messages, applies entries, and answers clients
	// before the log write is fsynced. The fsync happens on the next Tick,
	// so a crash in between loses writes that were already acknowledged.
	ApplyBeforeSync bool
}

// Config describes one replica.
type Config struct {
	ID            raft.ID
	Peers         []raft.ID
	ElectionTick  int
	HeartbeatTick int
	Rand          raft.Rand
	FS            vfs.FS
	// SnapshotEvery is how many applied entries trigger a snapshot.
	// Zero disables snapshots.
	SnapshotEvery uint64
	// RewriteBytes is the log size above which a snapshot also rewrites the
	// log file. Zero means 4 MiB.
	RewriteBytes  int64
	MaxMsgEntries int
	LeadLease     bool
	Bugs          Bugs
	// OnApply, if set, sees every applied entry in index order, including
	// re-application after a restart.
	OnApply func(raft.Entry)
}

var (
	// ErrNotLeader means the request has to go to another replica.
	ErrNotLeader = errors.New("not the leader")
	// ErrLeaderChanged means leadership moved while the request was in
	// flight. A write may or may not have been applied; retrying it with
	// the same session sequence number is safe.
	ErrLeaderChanged = errors.New("leadership changed before the request finished")
)

// WriteDone receives the outcome of a proposal.
type WriteDone func(kv.Result, error)

// ReadDone receives the outcome of a linearizable read.
type ReadDone func(value string, found bool, err error)

type pendingWrite struct {
	term uint64
	done WriteDone
}

type pendingRead struct {
	key  string
	done ReadDone
}

type confirmedRead struct {
	index uint64
	read  pendingRead
}

// Status is a point-in-time view for traces and the HTTP status endpoint.
type Status struct {
	ID        raft.ID   `json:"id"`
	Role      string    `json:"role"`
	Term      uint64    `json:"term"`
	Lead      raft.ID   `json:"lead"`
	Commit    uint64    `json:"commit"`
	Applied   uint64    `json:"applied"`
	LastIndex uint64    `json:"last_index"`
	SnapIndex uint64    `json:"snap_index"`
	Keys      int       `json:"keys"`
	Peers     []raft.ID `json:"peers,omitempty"`
}

// Node is not safe for concurrent use.
type Node struct {
	cfg    Config
	r      *raft.Raft
	w      *wal.WAL
	store  *kv.Store
	writes map[uint64]pendingWrite
	reads  map[uint64]pendingRead
	ready  []confirmedRead
	ctx    uint64
	dirty  bool
	leader bool
	torn   int64
}

// Open recovers a replica from cfg.FS. Call Flush before anything else so
// entries committed before a restart are applied.
func Open(cfg Config) (*Node, error) {
	if cfg.FS == nil {
		return nil, errors.New("node: FS is required")
	}
	if cfg.RewriteBytes == 0 {
		cfg.RewriteBytes = 4 << 20
	}
	w, st, err := wal.Open(cfg.FS)
	if err != nil {
		return nil, fmt.Errorf("node %d: %w", cfg.ID, err)
	}
	store := kv.New()
	if err := store.Restore(st.Snapshot.Data); err != nil {
		w.Close()
		return nil, fmt.Errorf("node %d: %w", cfg.ID, err)
	}
	r, err := raft.New(raft.Config{
		ID:            cfg.ID,
		Peers:         cfg.Peers,
		ElectionTick:  cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick,
		Rand:          cfg.Rand,
		LeadLease:     cfg.LeadLease,
		Bugs:          cfg.Bugs.Bugs,
		MaxMsgEntries: cfg.MaxMsgEntries,
		Term:          st.HardState.Term,
		Vote:          st.HardState.Vote,
		Commit:        st.HardState.Commit,
		Applied:       st.Snapshot.Index,
		Log:           st.Entries,
		Snapshot:      st.Snapshot,
	})
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("node %d: %w", cfg.ID, err)
	}
	return &Node{
		cfg:    cfg,
		r:      r,
		w:      w,
		store:  store,
		writes: map[uint64]pendingWrite{},
		reads:  map[uint64]pendingRead{},
		torn:   st.TornBytes,
	}, nil
}

// TornBytes is how much of the log tail Open discarded.
func (n *Node) TornBytes() int64 { return n.torn }

// Step hands one message to Raft. Messages for other replicas are ignored.
func (n *Node) Step(m raft.Message) {
	if m.To != n.cfg.ID {
		return
	}
	n.r.Step(m)
}

// Tick advances Raft's clock. With the ApplyBeforeSync canary this is also
// where the deferred fsync happens.
func (n *Node) Tick() error {
	if n.dirty {
		if err := n.w.Sync(); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
		n.dirty = false
	}
	n.r.Tick()
	return nil
}

// Propose starts a write. done runs from a later Flush.
func (n *Node) Propose(cmd kv.Command, done WriteDone) error {
	if err := cmd.Validate(); err != nil {
		return err
	}
	if cmd.Op == kv.OpGet {
		return errors.New("node: reads go through Read")
	}
	if _, ok := n.r.Propose(cmd.Encode()); !ok {
		return ErrNotLeader
	}
	n.writes[n.r.LastIndex()] = pendingWrite{term: n.r.Term(), done: done}
	return nil
}

// Read starts a linearizable read through ReadIndex. done runs from a later
// Flush once the store has applied everything up to the confirmed index.
func (n *Node) Read(key string, done ReadDone) error {
	if key == "" {
		return errors.New("node: empty key")
	}
	n.ctx++
	if _, ok := n.r.ReadIndex(n.ctx); !ok {
		return ErrNotLeader
	}
	n.reads[n.ctx] = pendingRead{key: key, done: done}
	return nil
}

// Flush persists, applies, and answers everything Raft has produced, and
// returns the messages that are now safe to send.
func (n *Node) Flush() ([]raft.Message, error) {
	var out []raft.Message
	for range 4 {
		rd := n.r.Ready()
		if isEmpty(rd) {
			break
		}
		if err := n.persist(rd); err != nil {
			return out, err
		}
		out = append(out, rd.Messages...)
		if err := n.apply(rd); err != nil {
			return out, err
		}
		n.r.Advance()
		if err := n.maybeSnapshot(); err != nil {
			return out, err
		}
	}
	n.noteRole()
	n.serveReads()
	return out, nil
}

func isEmpty(rd raft.Ready) bool {
	return !rd.SaveState && len(rd.Entries) == 0 && rd.TruncateFrom == 0 &&
		rd.Snapshot == nil && rd.ApplySnapshot == nil && len(rd.Messages) == 0 &&
		len(rd.Committed) == 0 && len(rd.ReadStates) == 0
}

func (n *Node) persist(rd raft.Ready) error {
	if rd.Snapshot != nil {
		if err := n.w.SaveSnapshot(*rd.Snapshot); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
	}
	var hs *raft.HardState
	if rd.SaveState {
		hs = &rd.HardState
	}
	if hs != nil || rd.TruncateFrom > 0 || len(rd.Entries) > 0 {
		if err := n.w.Append(hs, rd.TruncateFrom, rd.Entries); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
		if n.cfg.Bugs.ApplyBeforeSync {
			n.dirty = true
		} else if err := n.w.Sync(); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
	}
	if rd.Snapshot != nil && n.w.Size() > n.cfg.RewriteBytes {
		snap := n.r.Snap()
		if err := n.w.Rewrite(rd.HardState, snap.Index, snap.Term, n.r.Entries()); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
		n.dirty = false
	}
	return nil
}

func (n *Node) apply(rd raft.Ready) error {
	if s := rd.ApplySnapshot; s != nil {
		if err := n.store.Restore(s.Data); err != nil {
			return fmt.Errorf("node %d: %w", n.cfg.ID, err)
		}
		// Writes inside the snapshot will never be applied one by one here.
		// Their sessions remember the result, so a retry gets the answer.
		for _, idx := range sortedKeys(n.writes) {
			if idx <= s.Index {
				w := n.writes[idx]
				delete(n.writes, idx)
				w.done(kv.Result{}, ErrLeaderChanged)
			}
		}
	}
	for _, e := range rd.Committed {
		var res kv.Result
		if e.Type == raft.EntryCommand {
			cmd, err := kv.Decode(e.Data)
			if err != nil {
				return fmt.Errorf("node %d: entry %d: %w", n.cfg.ID, e.Index, err)
			}
			res = n.store.Apply(cmd)
		}
		if n.cfg.OnApply != nil {
			n.cfg.OnApply(e)
		}
		if w, ok := n.writes[e.Index]; ok {
			delete(n.writes, e.Index)
			if w.term == e.Term {
				w.done(res, nil)
			} else {
				w.done(kv.Result{}, ErrLeaderChanged)
			}
		}
	}
	for _, rs := range rd.ReadStates {
		if p, ok := n.reads[rs.Context]; ok {
			delete(n.reads, rs.Context)
			n.ready = append(n.ready, confirmedRead{index: rs.Index, read: p})
		}
	}
	return nil
}

func (n *Node) maybeSnapshot() error {
	every := n.cfg.SnapshotEvery
	applied := n.r.Applied()
	if every == 0 || applied < n.r.SnapIndex()+every {
		return nil
	}
	if _, err := n.r.Compact(applied, n.store.Snapshot()); err != nil {
		return fmt.Errorf("node %d: %w", n.cfg.ID, err)
	}
	return nil
}

// noteRole fails outstanding requests when this replica stops leading.
// Raft drops queued reads on a role change, so they would never finish.
func (n *Node) noteRole() {
	isLeader := n.r.Role() == raft.RoleLeader
	if n.leader && !isLeader {
		n.failAll(ErrLeaderChanged)
	}
	n.leader = isLeader
}

// Callbacks run in key order so a simulated run does not depend on map
// iteration order.
func (n *Node) failAll(err error) {
	for _, idx := range sortedKeys(n.writes) {
		w := n.writes[idx]
		delete(n.writes, idx)
		w.done(kv.Result{}, err)
	}
	for _, ctx := range sortedKeys(n.reads) {
		r := n.reads[ctx]
		delete(n.reads, ctx)
		r.done("", false, err)
	}
	for _, c := range n.ready {
		c.read.done("", false, err)
	}
	n.ready = nil
}

func (n *Node) serveReads() {
	applied := n.r.Applied()
	keep := n.ready[:0]
	for _, c := range n.ready {
		if c.index <= applied {
			v, ok := n.store.Get(c.read.key)
			c.read.done(v, ok, nil)
			continue
		}
		keep = append(keep, c)
	}
	n.ready = keep
}

// Status reports the replica's current view.
func (n *Node) Status() Status {
	return Status{
		ID:        n.cfg.ID,
		Role:      n.r.Role().String(),
		Term:      n.r.Term(),
		Lead:      n.r.Lead(),
		Commit:    n.r.Commit(),
		Applied:   n.r.Applied(),
		LastIndex: n.r.LastIndex(),
		SnapIndex: n.r.SnapIndex(),
		Keys:      n.store.Len(),
		Peers:     n.cfg.Peers,
	}
}

// Raft exposes the state machine for invariant checks. Callers must not
// drive it directly.
func (n *Node) Raft() *raft.Raft { return n.r }

func sortedKeys[V any](m map[uint64]V) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// Close fails pending requests and releases the log file without syncing,
// which is what a crash looks like to the rest of the node.
func (n *Node) Close() error {
	n.failAll(errors.New("node closed"))
	return n.w.Close()
}
