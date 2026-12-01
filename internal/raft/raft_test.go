package raft

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

type memStore struct {
	hs   HardState
	ents []Entry
	snap Snapshot
}

func (s *memStore) applyReady(rd Ready) {
	if rd.ApplySnapshot != nil {
		s.snap = *rd.ApplySnapshot
		s.snap.Data = append([]byte(nil), rd.ApplySnapshot.Data...)
		var keep []Entry
		for _, e := range s.ents {
			if e.Index > s.snap.Index {
				keep = append(keep, e)
			}
		}
		s.ents = keep
	}
	if rd.Snapshot != nil && rd.ApplySnapshot == nil {
		s.snap = *rd.Snapshot
		s.snap.Data = append([]byte(nil), rd.Snapshot.Data...)
		var keep []Entry
		for _, e := range s.ents {
			if e.Index > s.snap.Index {
				keep = append(keep, e)
			}
		}
		s.ents = keep
	}
	if rd.TruncateFrom > 0 {
		var keep []Entry
		for _, e := range s.ents {
			if e.Index < rd.TruncateFrom {
				keep = append(keep, e)
			}
		}
		s.ents = keep
	}
	for _, e := range rd.Entries {
		if e.Index <= s.snap.Index {
			continue
		}
		if n := len(s.ents); n > 0 && s.ents[n-1].Index >= e.Index {
			var keep []Entry
			for _, old := range s.ents {
				if old.Index < e.Index {
					keep = append(keep, old)
				}
			}
			s.ents = keep
		}
		s.ents = append(s.ents, e)
	}
	if rd.SaveState {
		s.hs = rd.HardState
	}
}

type cluster struct {
	t      *testing.T
	ids    []ID
	nodes  map[ID]*Raft
	store  map[ID]*memStore
	queue  []Message
	drop   func(Message) bool
	et, ht int
	bugs   Bugs
	reads  []ReadState
}

func newCluster(t *testing.T, n int, bugs Bugs) *cluster {
	t.Helper()
	c := &cluster{
		t:     t,
		nodes: map[ID]*Raft{},
		store: map[ID]*memStore{},
		et:    8,
		ht:    2,
		bugs:  bugs,
	}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, ID(i))
	}
	for _, id := range c.ids {
		c.store[id] = &memStore{}
		c.start(id)
	}
	return c
}

func (c *cluster) start(id ID) {
	c.t.Helper()
	st := c.store[id]
	src := rand.New(rand.NewPCG(uint64(id)*997+3, 11))
	r, err := New(Config{
		ID:            id,
		Peers:         append([]ID(nil), c.ids...),
		ElectionTick:  c.et,
		HeartbeatTick: c.ht,
		Rand:          src,
		Bugs:          c.bugs,
		Term:          st.hs.Term,
		Vote:          st.hs.Vote,
		Commit:        st.hs.Commit,
		Applied:       st.snap.Index,
		Log:           append([]Entry(nil), st.ents...),
		Snapshot:      st.snap,
	})
	if err != nil {
		c.t.Fatalf("start %d: %v", id, err)
	}
	c.nodes[id] = r
	c.drive(id, r.ready())
}

func (c *cluster) drive(id ID, rd Ready) {
	c.t.Helper()
	// Persistence is finished before messages enter the network.
	c.store[id].applyReady(rd)
	c.nodes[id].Advance()
	c.queue = append(c.queue, rd.Messages...)
	c.reads = append(c.reads, rd.ReadStates...)
}

func (c *cluster) deliverAll() {
	c.t.Helper()
	for guard := 0; guard < 20000; guard++ {
		if len(c.queue) == 0 {
			return
		}
		m := c.queue[0]
		c.queue = c.queue[1:]
		if c.drop != nil && c.drop(m) {
			continue
		}
		n := c.nodes[m.To]
		if n == nil {
			continue
		}
		c.drive(m.To, n.Step(m))
	}
	c.t.Fatalf("deliverAll did not drain: %d left", len(c.queue))
}

func (c *cluster) tick(id ID) {
	c.drive(id, c.nodes[id].Tick())
}

func (c *cluster) tickAll(n int) {
	c.tickOnly(n, c.ids)
}

func (c *cluster) tickOnly(n int, ids []ID) {
	for i := 0; i < n; i++ {
		for _, id := range ids {
			if c.nodes[id] == nil {
				continue
			}
			c.tick(id)
		}
		c.deliverAll()
	}
}

func (c *cluster) campaign(id ID) {
	c.t.Helper()
	// Tick only this server. The others answer RPCs but do not start elections.
	c.campaignAmong(id, []ID{id})
}

// waitLeader ticks ids until one of cands is the unique leader of that set.
func (c *cluster) waitLeader(cands, tick []ID) ID {
	c.t.Helper()
	for i := 0; i < c.et*8; i++ {
		for _, id := range tick {
			if c.nodes[id] == nil {
				continue
			}
			c.tick(id)
		}
		c.deliverAll()
		var found ID
		for _, id := range cands {
			if c.nodes[id] != nil && c.nodes[id].Role() == RoleLeader {
				if found != 0 {
					c.t.Fatalf("two leaders %d and %d\n%s", found, id, c.dump())
				}
				found = id
			}
		}
		if found != 0 {
			return found
		}
	}
	c.t.Fatalf("no leader among %v\n%s", cands, c.dump())
	return 0
}

// campaignAmong ticks only the given voters so a partitioned server can lose
// an election without its own timer firing. want is the server expected to win.
func (c *cluster) campaignAmong(want ID, ids []ID) {
	c.t.Helper()
	for i := 0; i < c.et*8; i++ {
		for _, id := range ids {
			if c.nodes[id] == nil {
				continue
			}
			c.tick(id)
		}
		c.deliverAll()
		if c.nodes[want] != nil && c.nodes[want].Role() == RoleLeader {
			return
		}
	}
	c.t.Fatalf("node %d did not become leader\n%s", want, c.dump())
}

func (c *cluster) propose(id ID, data []byte) {
	c.t.Helper()
	rd, ok := c.nodes[id].Propose(data)
	if !ok {
		c.t.Fatalf("node %d rejected proposal", id)
	}
	c.drive(id, rd)
}

func (c *cluster) leader() ID {
	var ids []ID
	for _, id := range c.ids {
		n := c.nodes[id]
		if n != nil && n.Role() == RoleLeader {
			ids = append(ids, id)
		}
	}
	if len(ids) != 1 {
		c.t.Fatalf("want 1 leader, got %v\n%s", ids, c.dump())
	}
	return ids[0]
}

func (c *cluster) dump() string {
	var b strings.Builder
	for _, id := range c.ids {
		n := c.nodes[id]
		if n == nil {
			fmt.Fprintf(&b, "n%d down\n", id)
			continue
		}
		fmt.Fprintf(&b, "n%d %s term=%d commit=%d applied=%d vote=%d lead=%d log=%v\n",
			id, n.Role(), n.Term(), n.Commit(), n.Applied(), n.Vote(), n.Lead(), n.Entries())
	}
	return b.String()
}

func (c *cluster) committedData(id ID) [][]byte {
	var out [][]byte
	for _, e := range c.nodes[id].Entries() {
		if e.Index > c.nodes[id].Commit() {
			break
		}
		if e.Type == EntryCommand {
			out = append(out, append([]byte(nil), e.Data...))
		}
	}
	// Commands that were compacted still live in the snapshot bytes for
	// higher-level tests. Here we only compare the log suffix plus the
	// store's entries at or below commit, including the snapshot boundary.
	return out
}

func TestSingleNodeCommitsProposal(t *testing.T) {
	c := newCluster(t, 1, Bugs{})
	c.campaign(1)
	c.propose(1, []byte("a"))
	c.deliverAll()
	n := c.nodes[1]
	if n.Commit() < 2 {
		t.Fatalf("commit=%d, want nop and proposal committed", n.Commit())
	}
	ents := n.Entries()
	if len(ents) != 2 || ents[1].Type != EntryCommand || !bytes.Equal(ents[1].Data, []byte("a")) {
		t.Fatalf("log=%v", ents)
	}
	if c.store[1].hs.Term == 0 || c.store[1].hs.Vote != 1 {
		t.Fatalf("hardstate not persisted: %+v", c.store[1].hs)
	}
}

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	if got := c.leader(); got != 1 {
		t.Fatalf("leader=%d", got)
	}
	c.propose(1, []byte("x"))
	c.tickAll(5)
	for _, id := range c.ids {
		data := c.committedData(id)
		if len(data) != 1 || !bytes.Equal(data[0], []byte("x")) {
			t.Fatalf("node %d committed %q\n%s", id, data, c.dump())
		}
	}
}

func TestFollowerRejectsConflictingSuffix(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	// Leave the proposal on the leader only. One replica is not a quorum of 3,
	// so the entry stays uncommitted and a new leader may overwrite it.
	c.propose(1, []byte("a"))
	c.queue = nil
	c.drop = func(m Message) bool { return m.From == 1 || m.To == 1 }
	lead := c.waitLeader([]ID{2, 3}, []ID{2, 3})
	c.propose(lead, []byte("b"))
	c.tickOnly(8, []ID{2, 3})
	c.drop = nil
	c.tickAll(40)
	for _, id := range c.ids {
		data := c.committedData(id)
		if len(data) != 1 || !bytes.Equal(data[0], []byte("b")) {
			t.Fatalf("node %d committed %q\n%s", id, data, c.dump())
		}
	}
}

func TestDoNotCommitOldTermByCount(t *testing.T) {
	src := rand.New(rand.NewPCG(4, 5))
	r, err := New(Config{
		ID: 1, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Log: []Entry{{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("old")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.role = RoleLeader
	r.term = 2
	r.prs[1].match = 1
	r.prs[2].match = 1
	r.prs[3].match = 1
	r.maybeCommit()
	if r.commit != 0 {
		t.Fatalf("committed old-term entry by replica count, commit=%d", r.commit)
	}
	r.append(EntryNop, nil)
	r.prs[1].match = r.log.lastIndex()
	r.prs[2].match = r.log.lastIndex()
	r.maybeCommit()
	if r.commit != r.log.lastIndex() {
		t.Fatalf("commit=%d last=%d", r.commit, r.log.lastIndex())
	}
	// The old entry is committed only as a prefix of the current-term entry.
	if r.commit < 1 {
		t.Fatal("old entry was not committed with the current-term entry")
	}
}

func TestCommitOldTermBugCommitsByCount(t *testing.T) {
	src := rand.New(rand.NewPCG(4, 5))
	r, err := New(Config{
		ID: 1, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Bugs: Bugs{CommitOldTerm: true},
		Log:  []Entry{{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("old")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.role = RoleLeader
	r.term = 2
	for _, id := range []ID{1, 2, 3} {
		r.prs[id].match = 1
	}
	r.maybeCommit()
	if r.commit != 1 {
		t.Fatalf("bug did not commit old term, commit=%d", r.commit)
	}
}

func TestVoteIsPersistedBeforeItIsGranted(t *testing.T) {
	src := rand.New(rand.NewPCG(9, 9))
	r, err := New(Config{
		ID: 3, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Term: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	rd := r.Step(Message{Type: MsgVote, From: 1, To: 3, Term: 5})
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("vote not granted: %+v", rd.Messages)
	}
	if !rd.SaveState || rd.HardState.Vote != 1 || rd.HardState.Term != 5 {
		t.Fatalf("grant sent without a durable vote: save=%v hs=%+v", rd.SaveState, rd.HardState)
	}

	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	granted := false
	for _, id := range []ID{2, 3} {
		if c.store[id].hs.Vote == 1 && c.store[id].hs.Term == c.nodes[1].Term() {
			granted = true
		}
	}
	if c.store[1].hs.Vote != 1 {
		t.Fatalf("leader did not persist its own vote: %+v", c.store[1].hs)
	}
	if !granted {
		t.Fatalf("no follower persisted a vote for the leader\n%s", c.dump())
	}
}

func TestSkipPersistVoteGrantsTwice(t *testing.T) {
	src := rand.New(rand.NewPCG(9, 9))
	r, err := New(Config{
		ID: 3, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Bugs: Bugs{SkipPersistVote: true},
		Term: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	rd := r.Step(Message{Type: MsgVote, From: 1, To: 3, Term: 5, Index: 0, LogTerm: 0})
	if r.Vote() != 0 {
		t.Fatalf("bug recorded votedFor=%d", r.Vote())
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("first grant not sent: %+v", rd.Messages)
	}
	r.Advance()
	rd = r.Step(Message{Type: MsgVote, From: 2, To: 3, Term: 5, Index: 0, LogTerm: 0})
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("second grant rejected: %+v vote=%d", rd.Messages, r.Vote())
	}
}

func TestPreVoteDoesNotDisruptLeader(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	term := c.nodes[1].Term()
	c.tickAll(c.ht + 1)
	// Isolate node 3. It must not increase its term while it only fails Pre-Vote.
	c.drop = func(m Message) bool { return m.From == 3 || m.To == 3 }
	isolated := c.nodes[3].Term()
	c.tickAll(c.et * 6)
	if c.nodes[3].Term() != isolated {
		t.Fatalf("isolated node bumped term %d -> %d", isolated, c.nodes[3].Term())
	}
	c.drop = nil
	c.tickAll(c.et * 3)
	if c.nodes[1].Term() != term || c.nodes[1].Role() != RoleLeader {
		t.Fatalf("leader disrupted\n%s", c.dump())
	}
}

func TestRestartKeepsVote(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	term := c.store[2].hs.Term
	vote := c.store[2].hs.Vote
	if vote == 0 {
		t.Fatalf("node 2 did not vote: %+v", c.store[2].hs)
	}
	c.nodes[2] = nil
	c.start(2)
	if c.nodes[2].Term() != term || c.nodes[2].Vote() != vote {
		t.Fatalf("restored term=%d vote=%d, stored term=%d vote=%d", c.nodes[2].Term(), c.nodes[2].Vote(), term, vote)
	}
	// A second candidate in the same term is rejected.
	rd := c.nodes[2].Step(Message{
		Type: MsgVote, From: 3, To: 2, Term: term, Index: 0, LogTerm: 0,
	})
	c.nodes[2].Advance()
	if len(rd.Messages) != 1 || !rd.Messages[0].Reject {
		t.Fatalf("voted twice after restart: %+v", rd.Messages)
	}
}

func TestSnapshotInstall(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	// Node 3 misses the writes, so its next index stays below the snapshot.
	c.drop = func(m Message) bool { return m.To == 3 || m.From == 3 }
	for i := 0; i < 6; i++ {
		c.propose(1, []byte{byte('a' + i)})
	}
	c.tickOnly(10, []ID{1, 2})
	lead := c.nodes[1]
	if lead.Commit() < 4 {
		t.Fatalf("commit=%d\n%s", lead.Commit(), c.dump())
	}
	snapIdx := lead.Commit()
	rd, err := lead.Compact(snapIdx, []byte("snap"))
	if err != nil {
		t.Fatal(err)
	}
	c.drive(1, rd)
	if c.nodes[1].Snap().Index != snapIdx {
		t.Fatalf("leader snap=%d want %d", c.nodes[1].Snap().Index, snapIdx)
	}
	c.drop = nil
	c.queue = nil
	c.tickAll(30)
	if c.nodes[3].Commit() < snapIdx {
		t.Fatalf("follower commit=%d snap=%d\n%s", c.nodes[3].Commit(), snapIdx, c.dump())
	}
	if c.nodes[3].Snap().Index < snapIdx && c.nodes[3].Applied() < snapIdx {
		t.Fatalf("follower did not install snapshot\n%s", c.dump())
	}
}

func TestReadIndexAfterQuorumHeartbeat(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	c.propose(1, []byte("v"))
	c.tickAll(5)
	rd, ok := c.nodes[1].ReadIndex(7)
	if !ok {
		t.Fatal("not leader")
	}
	if len(rd.ReadStates) != 0 {
		t.Fatalf("read confirmed without a heartbeat round: %+v", rd.ReadStates)
	}
	c.reads = nil
	c.drive(1, rd)
	c.deliverAll()
	if len(c.reads) != 1 || c.reads[0].Context != 7 || c.reads[0].Index != c.nodes[1].Commit() {
		t.Fatalf("reads=%+v commit=%d", c.reads, c.nodes[1].Commit())
	}
}

func TestReadIndexWaitsForCurrentTermCommit(t *testing.T) {
	src := rand.New(rand.NewPCG(2, 2))
	r, err := New(Config{
		ID: 1, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Term: 1,
		Log:  []Entry{{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("a")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.term = 2
	r.becomeLeader()
	r.Advance()
	rd, ok := r.ReadIndex(5)
	if !ok {
		t.Fatal("not leader")
	}
	if len(rd.ReadStates) != 0 || len(r.reads) != 0 || len(r.waitReads) != 1 {
		t.Fatalf("read served before the term-2 no-op committed: states=%+v reads=%d", rd.ReadStates, len(r.reads))
	}
	r.Advance()
	rd = r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 2})
	if r.Commit() != 2 {
		t.Fatalf("commit=%d", r.Commit())
	}
	if len(r.waitReads) != 0 || len(r.reads) != 1 {
		t.Fatalf("read not released: wait=%d reads=%d", len(r.waitReads), len(r.reads))
	}
	seq := r.reads[0].seq
	found := false
	for _, m := range rd.Messages {
		if m.Type == MsgApp && m.Context == seq {
			found = true
		}
	}
	if !found {
		t.Fatalf("no heartbeat carries read seq %d: %+v", seq, rd.Messages)
	}
	r.Advance()
	rd = r.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 2, Index: 2, Context: seq})
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Context != 5 || rd.ReadStates[0].Index != 2 {
		t.Fatalf("read states=%+v", rd.ReadStates)
	}
}

func TestReadIndexIgnoresAckFromEarlierHeartbeat(t *testing.T) {
	c := newCluster(t, 3, Bugs{})
	c.campaign(1)
	c.tickAll(3)
	n := c.nodes[1]
	rd, _ := n.ReadIndex(1)
	n.Advance()
	if len(rd.ReadStates) != 0 {
		t.Fatalf("states=%+v", rd.ReadStates)
	}
	seq := n.reads[0].seq
	// Responses to heartbeats sent before the read only show the follower
	// was in this term at some earlier time, not that it still is.
	for _, from := range []ID{2, 3} {
		rd = n.Step(Message{Type: MsgAppResp, From: from, To: 1, Term: n.Term(), Index: n.LastIndex(), Context: seq - 1})
		n.Advance()
		if len(rd.ReadStates) != 0 {
			t.Fatalf("read confirmed by a stale ack: %+v", rd.ReadStates)
		}
	}
	rd = n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.Term(), Index: n.LastIndex(), Context: seq})
	if len(rd.ReadStates) != 1 {
		t.Fatalf("read not confirmed by a fresh ack: %+v", rd.ReadStates)
	}
}

func TestStaleResponseIsIgnored(t *testing.T) {
	for _, bug := range []bool{false, true} {
		src := rand.New(rand.NewPCG(3, 4))
		r, err := New(Config{
			ID: 1, Peers: []ID{1, 2, 3},
			ElectionTick: 10, HeartbeatTick: 2, Rand: src,
			Bugs: Bugs{AcceptStaleResponses: bug},
			Term: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		r.startElection()
		r.Advance()
		// A grant from the term-4 election arrives after node 1 moved to term 5.
		r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 4})
		r.Advance()
		if bug && r.Role() != RoleLeader {
			t.Fatalf("bug: stale grant not counted, role=%s", r.Role())
		}
		if !bug && r.Role() == RoleLeader {
			t.Fatalf("leader in term %d from a term-4 grant", r.Term())
		}
	}
}

func TestLogUpToDate(t *testing.T) {
	cases := []struct {
		lastIdx, lastTerm uint64
		idx, term         uint64
		want              bool
	}{
		{0, 0, 0, 0, true},
		{2, 1, 1, 1, false},
		{2, 1, 2, 1, true},
		{2, 1, 3, 1, true},
		{2, 1, 1, 2, true},
		{2, 2, 5, 1, false},
	}
	for _, tc := range cases {
		l := &log{}
		if tc.lastIdx > 0 {
			l.ents = []Entry{{Index: tc.lastIdx, Term: tc.lastTerm}}
			// slice math requires snap alignment; build a contiguous prefix.
			l.ents = nil
			for i := uint64(1); i <= tc.lastIdx; i++ {
				term := uint64(1)
				if i == tc.lastIdx {
					term = tc.lastTerm
				}
				l.ents = append(l.ents, Entry{Index: i, Term: term})
			}
		}
		if got := l.isUpToDate(tc.idx, tc.term); got != tc.want {
			t.Errorf("last (%d,%d) candidate (%d,%d) = %v, want %v", tc.lastIdx, tc.lastTerm, tc.idx, tc.term, got, tc.want)
		}
	}
}

func TestFastBackupHint(t *testing.T) {
	l := &log{ents: []Entry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 1},
		{Index: 3, Term: 1},
		{Index: 4, Term: 4},
		{Index: 5, Term: 4},
		{Index: 6, Term: 5},
	}}
	term, idx := l.conflictHint(4)
	if term != 4 || idx != 4 {
		t.Fatalf("hint term=%d idx=%d", term, idx)
	}
	term, idx = l.conflictHint(9)
	if term != 0 || idx != 7 {
		t.Fatalf("short hint term=%d idx=%d", term, idx)
	}
	src := rand.New(rand.NewPCG(1, 1))
	lead, err := New(Config{
		ID: 1, Peers: []ID{1, 2},
		ElectionTick: 10, HeartbeatTick: 2, Rand: src,
		Term: 6,
		Log: []Entry{
			{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1},
			{Index: 4, Term: 4}, {Index: 5, Term: 4}, {Index: 6, Term: 5}, {Index: 7, Term: 6},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	lead.role = RoleLeader
	lead.prs[2].next = 7
	lead.prs[2].match = 0
	lead.Step(Message{
		Type: MsgAppResp, From: 2, To: 1, Term: 6,
		Reject: true, Index: 6, HintTerm: 2, HintIndex: 4,
	})
	// Leader does not have term 2, so next falls back to the follower's first index of that term.
	if lead.prs[2].next != 4 {
		t.Fatalf("next=%d, want 4", lead.prs[2].next)
	}
}

func TestRandomClusterConverges(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			c := newCluster(t, 3, Bugs{})
			rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
			for step := 0; step < 80; step++ {
				id := c.ids[rng.IntN(len(c.ids))]
				c.tick(id)
				if c.nodes[id].Role() == RoleLeader && rng.IntN(3) == 0 {
					c.propose(id, []byte{byte(step)})
				}
				// Deliver or drop each queued message.
				var left []Message
				for _, m := range c.queue {
					switch rng.IntN(10) {
					case 0:
						// drop
					case 1:
						left = append(left, m) // delay
					default:
						c.drive(m.To, c.nodes[m.To].Step(m))
					}
				}
				c.queue = left
			}
			c.drop = nil
			c.tickAll(40)
			c.assertConsistent()
		})
	}
}

func (c *cluster) assertConsistent() {
	c.t.Helper()
	type applied struct {
		term uint64
		data []byte
		typ  EntryType
	}
	seen := map[uint64]applied{}
	for _, id := range c.ids {
		n := c.nodes[id]
		for idx := uint64(1); idx <= n.Commit(); idx++ {
			e, ok := n.entry(idx)
			if !ok {
				continue
			}
			prev, ok := seen[idx]
			cur := applied{e.Term, e.Data, e.Type}
			if !ok {
				seen[idx] = cur
				continue
			}
			if prev.term != cur.term || prev.typ != cur.typ || !bytes.Equal(prev.data, cur.data) {
				c.t.Fatalf("commit mismatch at %d: %+v vs %+v\n%s", idx, prev, cur, c.dump())
			}
		}
	}
}

func (r *Raft) entry(index uint64) (Entry, bool) { return r.log.entry(index) }

func TestFigure8Sequence(t *testing.T) {
	// Paper Figure 8, driven through AppendEntries rather than a lucky election.
	//
	// Indexes: 1 is a committed no-op from term 1. Index 2 term 2 is entry A,
	// stored on S1 and S2 only. S5 had a conflicting term-3 entry there and is
	// gone. S1 is leader in term 4 and appends a no-op. Once A is acknowledged
	// by a majority, it is still from term 2, so it must not be committed.
	// Committing the term-4 no-op commits A with it.
	peers := []ID{1, 2, 3, 4, 5}
	nop := Entry{Index: 1, Term: 1, Type: EntryNop}
	a := Entry{Index: 2, Term: 2, Type: EntryCommand, Data: []byte("A")}
	mk := func(id ID, ents []Entry) *Raft {
		t.Helper()
		r, err := New(Config{
			ID: id, Peers: peers,
			ElectionTick: 10, HeartbeatTick: 2,
			Rand:     rand.New(rand.NewPCG(uint64(id), 7)),
			Term:     4,
			Log:      ents,
			Snapshot: Snapshot{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	s1 := mk(1, []Entry{nop, a})
	s2 := mk(2, []Entry{nop, a})
	s3 := mk(3, []Entry{nop})
	s1.role = RoleLeader
	s1.lead = 1
	s1.term = 4
	s1.append(EntryNop, nil) // index 3, term 4
	if s1.Commit() != 0 && s1.Commit() >= 2 {
		t.Fatalf("leader committed before replication, commit=%d", s1.Commit())
	}
	// S2 already stored A. S3 accepts A and nothing newer.
	rd := s3.Step(Message{
		Type: MsgApp, From: 1, To: 3, Term: 4,
		Index: 1, LogTerm: 1,
		Entries: []Entry{a},
		Commit:  1,
	})
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("S3 rejected A: %+v", rd.Messages)
	}
	s3.Advance()
	s1.Advance()
	s1.Step(rd.Messages[0])
	s1.prs[2].match = 2
	s1.maybeCommit()
	if s1.Commit() >= a.Index {
		term, _ := s1.LogTerm(s1.Commit())
		t.Fatalf("figure 8: commit=%d term=%d with only the old entry on a majority", s1.Commit(), term)
	}
	// Current-term no-op reaches S2 and S3.
	nop4, ok := s1.entry(3)
	if !ok || nop4.Term != 4 {
		t.Fatalf("missing term-4 no-op: %+v", nop4)
	}
	s1.Advance()
	for _, s := range []*Raft{s2, s3} {
		resp := s.Step(Message{
			Type: MsgApp, From: 1, To: s.ID(), Term: 4,
			Index: 2, LogTerm: 2,
			Entries: []Entry{nop4},
			Commit:  s1.Commit(),
		})
		s.Advance()
		if len(resp.Messages) != 1 || resp.Messages[0].Reject {
			t.Fatalf("node %d rejected no-op: %+v log=%v", s.ID(), resp.Messages, s.Entries())
		}
		s1.Step(resp.Messages[0])
		s1.Advance()
	}
	if s1.Commit() < 3 {
		t.Fatalf("current-term entry did not commit, commit=%d", s1.Commit())
	}
	term, _ := s1.LogTerm(s1.Commit())
	if term != 4 {
		t.Fatalf("commit term=%d", term)
	}
}

func TestLeaderLeaseRead(t *testing.T) {
	src := rand.New(rand.NewPCG(8, 8))
	r, err := New(Config{
		ID: 1, Peers: []ID{1, 2, 3},
		ElectionTick: 10, HeartbeatTick: 2,
		Rand: src, LeadLease: true, Term: 1,
		Log:    []Entry{{Index: 1, Term: 1, Type: EntryNop}},
		Commit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.role = RoleLeader
	r.lead = 1
	r.ackedOnce = true
	r.electionElapsed = 1
	r.prs[2].live = true
	rd, ok := r.ReadIndex(5)
	if !ok {
		t.Fatal("not leader")
	}
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Context != 5 {
		t.Fatalf("lease did not serve the read: %+v", rd.ReadStates)
	}
	if len(rd.Messages) != 0 {
		t.Fatalf("lease read sent RPCs: %+v", rd.Messages)
	}
}
