package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/abood-lmao/faultline/internal/kv"
	"github.com/abood-lmao/faultline/internal/node"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
)

// runFigure8 executes the interleaving in Figure 8 of the Raft paper on a
// five-node cluster. The correct commit rule leaves the divergent entry
// uncommitted, so the server that holds the other copy can be elected
// without a safety violation. Committing that entry by replica count
// makes the same election lose a committed command.
func runFigure8(cfg Config) (*Summary, *Trace) {
	f := newFig8(cfg)
	sum := &Summary{Seed: cfg.Seed, Params: Params{Nodes: 5, Clients: 1, Keys: 1}}
	if err := f.play(); err != nil && f.viol == nil {
		f.violate("scenario", "%v", err)
	}
	sum.OK = f.viol == nil
	sum.Violation = f.viol
	sum.Commit = f.maxCommit
	sum.Leaders = len(f.led)
	if cfg.Trace {
		return sum, &Trace{
			Seed: cfg.Seed, Nodes: []uint64{1, 2, 3, 4, 5}, Bug: cfg.BugName,
			Events: f.events, Result: sum,
		}
	}
	return sum, nil
}

type figNode struct {
	id   raft.ID
	disk *vfs.Mem
	n    *node.Node
}

type fig8 struct {
	ids        []raft.ID
	nodes      map[raft.ID]*figNode
	bugs       node.Bugs
	led        map[uint64]raft.ID
	committed  map[uint64]raft.Entry
	commitTerm map[uint64]uint64
	maxCommit  uint64
	viol       *Violation
	events     []Event
	now        int64
}

func newFig8(cfg Config) *fig8 {
	ids := []raft.ID{1, 2, 3, 4, 5}
	f := &fig8{
		ids:        ids,
		nodes:      map[raft.ID]*figNode{},
		bugs:       cfg.Bugs,
		led:        map[uint64]raft.ID{},
		committed:  map[uint64]raft.Entry{},
		commitTerm: map[uint64]uint64{},
	}
	for _, id := range ids {
		id := id
		disk := vfs.NewMem()
		nd := &figNode{id: id, disk: disk}
		f.nodes[id] = nd
		n, err := node.Open(node.Config{
			ID: id, Peers: ids,
			ElectionTick: 8, HeartbeatTick: 2,
			Rand:          rand.New(rand.NewPCG(uint64(id), 8)),
			FS:            disk,
			MaxMsgEntries: 1,
			Bugs:          cfg.Bugs,
			OnApply:       func(e raft.Entry) { f.onApply(id, e) },
		})
		if err != nil {
			f.violate("scenario", "open %d: %v", id, err)
			return f
		}
		nd.n = n
		f.flush(id)
	}
	return f
}

func (f *fig8) play() error {
	if f.viol != nil {
		return nil
	}
	// S1 leads term 1 and commits a no-op at index 1 on S1, S2, S3, S4, S5.
	if err := f.elect(1, []raft.ID{2, 3}); err != nil {
		return err
	}
	for _, id := range []raft.ID{2, 3, 4, 5} {
		if err := f.replicate(1, id, 6); err != nil {
			return err
		}
	}
	if c := f.nodes[1].n.Raft().Commit(); c < 1 {
		return fmt.Errorf("index 1 did not commit: %s", f.dump())
	}
	// A client command at index 2 reaches only S2.
	if err := f.nodes[1].n.Propose(kv.Command{
		Op: kv.OpPut, Key: "k", Value: "from-1", Client: 1, Seq: 1,
	}, func(kv.Result, error) {}); err != nil {
		return err
	}
	f.flush(1)
	if err := f.replicate(1, 2, 6); err != nil {
		return err
	}
	if f.nodes[2].n.Raft().LastIndex() < 2 {
		return fmt.Errorf("S2 missed index 2: %s", f.dump())
	}
	f.crash(1)

	// S5 is elected by servers that do not have index 2, and writes a
	// conflicting entry there. It crashes before replicating it.
	if err := f.elect(5, []raft.ID{3, 4}); err != nil {
		return err
	}
	if f.nodes[5].n.Raft().LastIndex() < 2 {
		return fmt.Errorf("S5 did not append at index 2: %s", f.dump())
	}
	f.crash(5)

	// S1 returns and is elected. Index 2 is its old command. A new no-op
	// sits after it. S3 and S4 learn index 2 and nothing newer.
	if err := f.restart(1); err != nil {
		return err
	}
	if err := f.elect(1, []raft.ID{2, 3}); err != nil {
		return err
	}
	for _, id := range []raft.ID{3, 4} {
		if err := f.catchUpTo(1, id, 2); err != nil {
			return err
		}
	}
	// S5 returns with the conflicting copy and wins, because that copy's
	// term is newer than what S3 and S4 store at index 2.
	if err := f.restart(5); err != nil {
		return err
	}
	if err := f.elect(5, []raft.ID{3, 4}); err != nil {
		return err
	}
	return nil
}

func (f *fig8) elect(cand raft.ID, voters []raft.ID) error {
	allow := map[raft.ID]bool{cand: true}
	for _, v := range voters {
		allow[v] = true
	}
	for round := 0; round < 6; round++ {
		// A pre-vote reply carries the voter's own term. A voter left
		// behind by an earlier election would answer with a stale term
		// and the candidate would ignore the grant. Catch them up first.
		term := f.nodes[cand].n.Raft().Term()
		for _, v := range voters {
			if f.nodes[v].n.Raft().Term() < term {
				f.nodes[v].n.Step(raft.Message{
					Type: raft.MsgApp, From: cand, To: v, Term: term,
				})
				f.flush(v)
			}
			for i := 0; i < 20; i++ {
				if err := f.nodes[v].n.Tick(); err != nil {
					return err
				}
				f.flush(v)
			}
		}
		for i := 0; i < 40; i++ {
			if err := f.nodes[cand].n.Tick(); err != nil {
				return err
			}
			f.exchange(cand, allow, true)
			if f.nodes[cand].n.Raft().Role() == raft.RoleLeader {
				f.observe(cand)
				return nil
			}
		}
	}
	return fmt.Errorf("node %d did not win an election: %s", cand, f.dump())
}

// replicate exchanges appends until `to` has caught the leader's last index,
// or rounds run out.
func (f *fig8) replicate(from, to raft.ID, rounds int) error {
	allow := map[raft.ID]bool{from: true, to: true}
	for i := 0; i < rounds; i++ {
		if f.nodes[to].n.Raft().LastIndex() >= f.nodes[from].n.Raft().LastIndex() &&
			f.nodes[to].n.Raft().Commit() >= f.nodes[from].n.Raft().Commit() {
			return nil
		}
		if err := f.nodes[from].n.Tick(); err != nil {
			return err
		}
		f.exchange(from, allow, false)
	}
	if f.nodes[to].n.Raft().LastIndex() < f.nodes[from].n.Raft().LastIndex() {
		return fmt.Errorf("node %d did not catch node %d: %s", to, from, f.dump())
	}
	return nil
}

// catchUpTo replicates until `to` has at least index, but stops before a
// later entry is installed. One entry per message makes that a real stop.
func (f *fig8) catchUpTo(from, to raft.ID, index uint64) error {
	for i := 0; i < 8; i++ {
		if f.nodes[to].n.Raft().LastIndex() >= index {
			return nil
		}
		// One round trip only. A pipelined second entry would be the
		// current-term no-op, which closes the Figure 8 window.
		if err := f.nodes[from].n.Tick(); err != nil {
			return err
		}
		for _, m := range f.flush(from) {
			if m.To != to {
				continue
			}
			f.nodes[to].n.Step(m)
			for _, r := range f.flush(to) {
				if r.To != from {
					continue
				}
				f.nodes[from].n.Step(r)
				f.flush(from)
			}
		}
	}
	if f.nodes[to].n.Raft().LastIndex() >= index {
		return nil
	}
	return fmt.Errorf("node %d did not reach index %d: %s", to, index, f.dump())
}

func (f *fig8) exchange(focus raft.ID, allow map[raft.ID]bool, votesOnly bool) {
	var q []raft.Message
	q = append(q, f.pending(focus)...)
	for n := 0; n < 40 && len(q) > 0; n++ {
		m := q[0]
		q = q[1:]
		if !allow[m.To] || f.nodes[m.To].n == nil {
			continue
		}
		if votesOnly && !isVoteMsg(m.Type) {
			continue
		}
		f.nodes[m.To].n.Step(m)
		out := f.flush(m.To)
		for _, r := range out {
			if votesOnly && !isVoteMsg(r.Type) {
				continue
			}
			// The candidate's own requests have to reach voters, and
			// their replies have to come back. Nothing else does.
			if (r.From == focus && allow[r.To]) || r.To == focus {
				q = append(q, r)
			}
		}
	}
}

func (f *fig8) pending(id raft.ID) []raft.Message {
	// Tick once so a leader sends a heartbeat, then take what Flush emits.
	if f.nodes[id].n.Raft().Role() == raft.RoleLeader {
		_ = f.nodes[id].n.Tick()
	}
	return f.flush(id)
}

func (f *fig8) flush(id raft.ID) []raft.Message {
	nd := f.nodes[id]
	if nd.n == nil {
		return nil
	}
	msgs, err := nd.n.Flush()
	if err != nil {
		f.violate("scenario", "flush %d: %v", id, err)
		return nil
	}
	f.observe(id)
	f.now++
	return msgs
}

func (f *fig8) crash(id raft.ID) {
	nd := f.nodes[id]
	if nd.n == nil {
		return
	}
	_ = nd.n.Close()
	nd.n = nil
	nd.disk.Crash(rand.New(rand.NewPCG(uint64(id), 9)), false)
	f.events = append(f.events, Event{T: f.now, Kind: EvCrash, Node: uint64(id)})
}

func (f *fig8) restart(id raft.ID) error {
	nd := f.nodes[id]
	idCopy := id
	n, err := node.Open(node.Config{
		ID: id, Peers: f.ids,
		ElectionTick: 8, HeartbeatTick: 2,
		Rand:          rand.New(rand.NewPCG(uint64(id), uint64(f.now)+3)),
		FS:            nd.disk,
		MaxMsgEntries: 1,
		Bugs:          f.bugs,
		OnApply:       func(e raft.Entry) { f.onApply(idCopy, e) },
	})
	if err != nil {
		return err
	}
	nd.n = n
	f.flush(id)
	f.events = append(f.events, Event{T: f.now, Kind: EvRestart, Node: uint64(id)})
	return nil
}

func (f *fig8) onApply(id raft.ID, e raft.Entry) {
	if prev, ok := f.committed[e.Index]; ok {
		if prev.Term != e.Term || string(prev.Data) != string(e.Data) {
			f.violate("state-machine-safety", "index %d applied as term %d %q and as term %d %q",
				e.Index, prev.Term, prev.Data, e.Term, e.Data)
		}
		return
	}
	f.committed[e.Index] = raft.Entry{Index: e.Index, Term: e.Term, Type: e.Type, Data: append([]byte(nil), e.Data...)}
	f.commitTerm[e.Index] = f.nodes[id].n.Raft().Term()
	if e.Index > f.maxCommit {
		f.maxCommit = e.Index
	}
}

func (f *fig8) observe(id raft.ID) {
	nd := f.nodes[id]
	if nd.n == nil {
		return
	}
	st := nd.n.Status()
	f.events = append(f.events, Event{
		T: f.now, Kind: EvState, Node: uint64(id), Role: st.Role,
		Term: st.Term, Commit: st.Commit, Last: st.LastIndex, Lead: uint64(st.Lead),
	})
	if st.Role != raft.RoleLeader.String() {
		return
	}
	if prev, ok := f.led[st.Term]; ok && prev != id {
		f.violate("election-safety", "nodes %d and %d both lead term %d", prev, id, st.Term)
		return
	}
	if _, ok := f.led[st.Term]; ok {
		return
	}
	f.led[st.Term] = id
	f.checkLeader(id)
}

func (f *fig8) checkLeader(id raft.ID) {
	r := f.nodes[id].n.Raft()
	for idx := uint64(1); idx <= f.maxCommit; idx++ {
		ct, ok := f.commitTerm[idx]
		if !ok || ct >= r.Term() {
			continue
		}
		c := f.committed[idx]
		got, have := r.LogTerm(idx)
		if !have || got != c.Term || idx > r.LastIndex() {
			f.violate("leader-completeness", "node %d leads term %d with last index %d, but index %d term %d was committed in term %d",
				id, r.Term(), r.LastIndex(), idx, c.Term, ct)
			return
		}
	}
}

func (f *fig8) violate(check, format string, args ...any) {
	if f.viol != nil {
		return
	}
	f.viol = &Violation{Check: check, T: f.now, Detail: fmt.Sprintf(format, args...)}
	f.events = append(f.events, Event{T: f.now, Kind: EvViolation, Check: check, Detail: f.viol.Detail})
}

func (f *fig8) dump() string {
	s := ""
	for _, id := range f.ids {
		nd := f.nodes[id]
		if nd.n == nil {
			s += fmt.Sprintf(" %d=down", id)
			continue
		}
		st := nd.n.Status()
		s += fmt.Sprintf(" %d=%s/t%d/c%d/l%d", id, st.Role, st.Term, st.Commit, st.LastIndex)
	}
	return s
}

func isVoteMsg(t raft.MsgType) bool {
	switch t {
	case raft.MsgVote, raft.MsgVoteResp, raft.MsgPreVote, raft.MsgPreVoteResp:
		return true
	default:
		return false
	}
}
