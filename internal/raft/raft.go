package raft

import (
	"fmt"
	"sort"
)

// Role is a server's election state. PreCandidate is the Pre-Vote phase
// from Ongaro's dissertation §9.6: the server is asking whether it could
// win an election, without incrementing its term.
type Role uint8

const (
	RoleFollower Role = iota
	RolePreCandidate
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RolePreCandidate:
		return "pre-candidate"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		return "unknown"
	}
}

// MsgType is one Raft RPC, or a local proposal / read.
type MsgType string

const (
	MsgApp         MsgType = "app"
	MsgAppResp     MsgType = "app_resp"
	MsgVote        MsgType = "vote"
	MsgVoteResp    MsgType = "vote_resp"
	MsgPreVote     MsgType = "prevote"
	MsgPreVoteResp MsgType = "prevote_resp"
	MsgSnap        MsgType = "snap"
	MsgSnapResp    MsgType = "snap_resp"
	MsgProp        MsgType = "prop"
	MsgRead        MsgType = "read"
)

// EntryType distinguishes client commands from the no-op a leader appends
// at the start of its term. That no-op is how a leader commits entries it
// inherited from earlier terms (paper §5.4.2).
type EntryType uint8

const (
	EntryNop EntryType = iota + 1
	EntryCommand
)

// ID is a cluster member. Zero means "nobody" (no vote, no leader).
type ID uint64

// Entry is one log record. Index is 1-based and contiguous.
type Entry struct {
	Term  uint64    `json:"term"`
	Index uint64    `json:"index"`
	Type  EntryType `json:"type"`
	Data  []byte    `json:"data,omitempty"`
}

// HardState is the state that must hit stable storage before an RPC that
// depends on it is sent. Commit is included so a restart does not forget
// what was already covered by a quorum.
type HardState struct {
	Term   uint64 `json:"term"`
	Vote   ID     `json:"vote"`
	Commit uint64 `json:"commit"`
}

// Snapshot is a compacted prefix of the log. Data is the state machine at Index.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data,omitempty"`
}

// Message is a single input to or output from the state machine.
// Term 0 marks a local message (propose, read). HintTerm/HintIndex are the
// conflict hint a follower returns when it rejects AppendEntries.
type Message struct {
	Type      MsgType   `json:"type"`
	From      ID        `json:"from"`
	To        ID        `json:"to"`
	Term      uint64    `json:"term"`
	LogTerm   uint64    `json:"log_term,omitempty"`
	Index     uint64    `json:"index,omitempty"`
	Entries   []Entry   `json:"entries,omitempty"`
	Commit    uint64    `json:"commit,omitempty"`
	Reject    bool      `json:"reject,omitempty"`
	HintTerm  uint64    `json:"hint_term,omitempty"`
	HintIndex uint64    `json:"hint_index,omitempty"`
	Snapshot  *Snapshot `json:"snapshot,omitempty"`
	Context   uint64    `json:"context,omitempty"`
}

// ReadState is a linearizable read that has been confirmed by a quorum.
// The caller serves it once the state machine has applied through Index.
type ReadState struct {
	Index   uint64
	Context uint64
}

// Bugs are the deliberately wrong code paths exercised by the simulator.
// The zero value is the paper algorithm. Serve never sets these.
type Bugs struct {
	// SkipPersistVote grants a RequestVote without recording votedFor.
	// That is the state left by a crash between the response and the disk write.
	SkipPersistVote bool
	// CommitOldTerm commits a prefix once it is on a quorum, even when the
	// entry at that index is from an older term (paper Figure 8).
	CommitOldTerm bool
	// AcceptStaleResponses handles vote and append responses from earlier
	// terms as if they were current, so a delayed grant from an old election
	// counts toward a new one.
	AcceptStaleResponses bool
}

// Rand is the only source of randomness inside the state machine.
// It matches math/rand/v2 so a seeded *rand.Rand can be passed in.
type Rand interface {
	IntN(n int) int
}

// Config restores a server. Log entries must start at Snapshot.Index+1.
// Applied is the last index already reflected in the state machine.
type Config struct {
	ID            ID
	Peers         []ID
	ElectionTick  int
	HeartbeatTick int
	Rand          Rand
	LeadLease     bool
	Bugs          Bugs
	// MaxMsgEntries caps the entries in one AppendEntries. Zero means 32.
	MaxMsgEntries int

	Term     uint64
	Vote     ID
	Commit   uint64
	Applied  uint64
	Log      []Entry
	Snapshot Snapshot
}

// Ready is what the caller must do after a Step or Tick.
//
// If SaveState, SaveLog, TruncateFrom, or Snapshot is set, that durable
// write has to finish before Messages are handed to the network. Committed
// entries are applied after that write. This ordering is the caller's job;
// the state machine does no IO.
type Ready struct {
	HardState     HardState
	SaveState     bool
	Entries       []Entry
	SaveLog       bool
	TruncateFrom  uint64
	Snapshot      *Snapshot
	ApplySnapshot *Snapshot
	Messages      []Message
	Committed     []Entry
	ReadStates    []ReadState
}

// Raft is a pure Raft state machine. It has no goroutines, no clock, and no IO.
// Time passes only through Tick. The caller serializes Step, Tick, Propose,
// ReadIndex, and Compact, and calls Advance after it has accepted the Ready.
type Raft struct {
	id            ID
	peers         []ID
	electionTick  int
	heartbeatTick int
	rand          Rand
	leadLease     bool
	bugs          Bugs

	role    Role
	term    uint64
	vote    ID
	lead    ID
	commit  uint64
	applied uint64
	log     log

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	ticks            int

	prs map[ID]*progress

	yes map[ID]bool
	no  map[ID]bool

	msgs       []Message
	unstable   []Entry
	truncFrom  uint64
	snapSave   *Snapshot
	applySnap  *Snapshot
	hsDirty    bool
	committed  []Entry
	queuedTo   uint64
	readStates []ReadState
	reads      []*readReq
	waitReads  []uint64
	readSeq    uint64
	ackedOnce  bool
	maxAppend  int
}

type progress struct {
	next     uint64
	match    uint64
	live     bool
	snapTick int
}

type readReq struct {
	ctx   uint64
	seq   uint64
	index uint64
	acks  map[ID]bool
}

const maxAppend = 32

// New builds a follower from persisted state. The first Ready may contain
// entries that were committed before the last shutdown and still need to be
// applied. Callers must Advance after handling that Ready.
func New(cfg Config) (*Raft, error) {
	if cfg.ID == 0 {
		return nil, fmt.Errorf("raft: id is required")
	}
	if cfg.Rand == nil {
		return nil, fmt.Errorf("raft: rand is required")
	}
	if cfg.ElectionTick < 2 || cfg.HeartbeatTick < 1 || cfg.HeartbeatTick >= cfg.ElectionTick {
		return nil, fmt.Errorf("raft: need 1 <= heartbeat tick < election tick")
	}
	peers := append([]ID(nil), cfg.Peers...)
	if len(peers) == 0 {
		peers = []ID{cfg.ID}
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
	found := false
	for i, id := range peers {
		if id == 0 {
			return nil, fmt.Errorf("raft: peer id 0")
		}
		if i > 0 && peers[i] == peers[i-1] {
			return nil, fmt.Errorf("raft: duplicate peer %d", id)
		}
		if id == cfg.ID {
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("raft: peers do not include self %d", cfg.ID)
	}
	if err := validateLog(cfg.Snapshot.Index, cfg.Log); err != nil {
		return nil, err
	}
	r := &Raft{
		id:            cfg.ID,
		peers:         peers,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		rand:          cfg.Rand,
		leadLease:     cfg.LeadLease,
		bugs:          cfg.Bugs,
		maxAppend:     cfg.MaxMsgEntries,
		role:          RoleFollower,
		term:          cfg.Term,
		vote:          cfg.Vote,
		commit:        cfg.Commit,
		applied:       cfg.Applied,
		queuedTo:      cfg.Applied,
		prs:           make(map[ID]*progress, len(peers)),
		yes:           map[ID]bool{},
		no:            map[ID]bool{},
	}
	r.log.snapIndex = cfg.Snapshot.Index
	r.log.snapTerm = cfg.Snapshot.Term
	r.log.snapData = append([]byte(nil), cfg.Snapshot.Data...)
	r.log.ents = cloneEntries(cfg.Log)
	if r.commit < r.log.snapIndex {
		r.commit = r.log.snapIndex
	}
	if r.commit > r.log.lastIndex() {
		r.commit = r.log.lastIndex()
	}
	if r.applied < r.log.snapIndex {
		r.applied = r.log.snapIndex
		r.queuedTo = r.log.snapIndex
	}
	for _, id := range peers {
		r.prs[id] = &progress{next: r.log.lastIndex() + 1}
	}
	r.rollTimeout()
	r.noteCommitted()
	return r, nil
}

func (r *Raft) ID() ID          { return r.id }
func (r *Raft) Role() Role      { return r.role }
func (r *Raft) Term() uint64    { return r.term }
func (r *Raft) Vote() ID        { return r.vote }
func (r *Raft) Lead() ID        { return r.lead }
func (r *Raft) Commit() uint64  { return r.commit }
func (r *Raft) Applied() uint64 { return r.applied }
func (r *Raft) LastIndex() uint64 {
	return r.log.lastIndex()
}
func (r *Raft) LogTerm(index uint64) (uint64, bool) { return r.log.term(index) }
func (r *Raft) Entries() []Entry                    { return r.log.entries() }
func (r *Raft) Snap() Snapshot                      { return r.log.snapshot() }
func (r *Raft) SnapIndex() uint64                   { return r.log.snapIndex }

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *Raft) appendLimit() int {
	if r.maxAppend > 0 {
		return r.maxAppend
	}
	return maxAppend
}

func (r *Raft) rollTimeout() {
	// Paper §5.2: election timeouts are spread across a fixed window so
	// split votes are uncommon. The width equals the base timeout.
	r.electionTimeout = r.electionTick + r.rand.IntN(r.electionTick)
}

// Tick advances election and heartbeat timers by one unit.
func (r *Raft) Tick() Ready {
	r.ticks++
	if r.role == RoleLeader {
		r.tickLeader()
	} else {
		r.electionElapsed++
		if r.electionElapsed >= r.electionTimeout {
			r.hup()
		}
	}
	return r.ready()
}

func (r *Raft) tickLeader() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if len(r.peers) > 1 && !r.quorumLive() {
			// Dissertation check-quorum: a leader that cannot hear a majority
			// is not allowed to keep answering as leader.
			r.becomeFollower(r.term, 0)
			return
		}
		for _, id := range r.peers {
			if id != r.id {
				r.prs[id].live = false
			}
		}
	}
	if r.heartbeatElapsed >= r.heartbeatTick {
		r.heartbeatElapsed = 0
		r.bcastAppend()
	}
}

// Step applies one message. Local messages use term 0.
func (r *Raft) Step(m Message) Ready {
	if m.Type == MsgProp || m.Type == MsgRead {
		r.stepLocal(m)
		return r.ready()
	}
	if m.Term > r.term {
		// A server that has heard from a leader recently ignores a vote
		// request instead of bumping its term. This is what makes Pre-Vote
		// safe against a server that was partitioned and rejoins.
		if (m.Type == MsgVote || m.Type == MsgPreVote) && r.heardLeaderRecently() {
			return r.ready()
		}
		if m.Type != MsgPreVote {
			lead := ID(0)
			if m.Type == MsgApp || m.Type == MsgSnap {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	} else if m.Term < r.term && m.Term != 0 {
		if !r.bugs.AcceptStaleResponses || !isResponse(m.Type) {
			r.rejectStale(m)
			return r.ready()
		}
		m.Term = r.term
	}
	switch m.Type {
	case MsgVote:
		r.handleVote(m, false)
	case MsgPreVote:
		r.handleVote(m, true)
	case MsgVoteResp:
		r.tally(m, false)
	case MsgPreVoteResp:
		r.tally(m, true)
	case MsgApp:
		r.handleAppend(m)
	case MsgAppResp:
		r.handleAppendResp(m)
	case MsgSnap:
		r.handleSnap(m)
	case MsgSnapResp:
		r.handleSnapResp(m)
	}
	return r.ready()
}

// Propose appends a client command. The bool is false when this server is
// not the leader; the caller should retry elsewhere.
func (r *Raft) Propose(data []byte) (Ready, bool) {
	if r.role != RoleLeader {
		return r.ready(), false
	}
	r.append(EntryCommand, data)
	r.bcastAppend()
	return r.ready(), true
}

// ReadIndex starts a linearizable read (dissertation §6.4). The read is
// answered by a ReadState in a later Ready, or dropped if this server stops
// being leader first; callers time out and retry.
//
// With LeadLease set, a leader that still holds a quorum acknowledgement
// returns immediately. The lease assumes clocks run at close enough rates
// that another server cannot win an election before it expires; the
// simulator's skewed ticks can break that, so the default is off.
func (r *Raft) ReadIndex(ctx uint64) (Ready, bool) {
	if r.role != RoleLeader {
		return r.ready(), false
	}
	r.queueRead(ctx)
	return r.ready(), true
}

// Compact discards the log prefix through index after the state machine has
// snapshotted it. index must already be applied.
func (r *Raft) Compact(index uint64, data []byte) (Ready, error) {
	if index <= r.log.snapIndex {
		return r.ready(), nil
	}
	if index > r.applied {
		return Ready{}, fmt.Errorf("raft: compact %d past applied %d", index, r.applied)
	}
	term, ok := r.log.term(index)
	if !ok {
		return Ready{}, fmt.Errorf("raft: compact index %d is not in the log", index)
	}
	snap := Snapshot{Index: index, Term: term, Data: append([]byte(nil), data...)}
	if err := r.log.compact(snap); err != nil {
		return Ready{}, err
	}
	var keep []Entry
	for _, e := range r.unstable {
		if e.Index > index {
			keep = append(keep, e)
		}
	}
	r.unstable = keep
	cp := r.log.snapshot()
	r.snapSave = &cp
	return r.ready(), nil
}

// Advance drops the output buffers. Call it only after the Ready has been
// persisted and its messages are safe to send.
func (r *Raft) Advance() {
	if len(r.committed) > 0 {
		r.applied = r.committed[len(r.committed)-1].Index
	}
	r.msgs = nil
	r.unstable = nil
	r.committed = nil
	r.readStates = nil
	r.hsDirty = false
	r.truncFrom = 0
	r.snapSave = nil
	r.applySnap = nil
}

// Ready returns the outputs accumulated since the last Advance. Step and
// Tick return the same value; callers that batch several inputs can ignore
// those and read Ready once.
func (r *Raft) Ready() Ready { return r.ready() }

func (r *Raft) ready() Ready {
	rd := Ready{
		HardState:    HardState{Term: r.term, Vote: r.vote, Commit: r.commit},
		SaveState:    r.hsDirty,
		Entries:      cloneEntries(r.unstable),
		SaveLog:      len(r.unstable) > 0,
		TruncateFrom: r.truncFrom,
		Messages:     cloneMsgs(r.msgs),
		Committed:    cloneEntries(r.committed),
		ReadStates:   append([]ReadState(nil), r.readStates...),
	}
	if r.snapSave != nil {
		s := *r.snapSave
		s.Data = append([]byte(nil), r.snapSave.Data...)
		rd.Snapshot = &s
	}
	if r.applySnap != nil {
		s := *r.applySnap
		s.Data = append([]byte(nil), r.applySnap.Data...)
		rd.ApplySnapshot = &s
	}
	return rd
}

func (r *Raft) stepLocal(m Message) {
	switch m.Type {
	case MsgProp:
		if r.role != RoleLeader || len(m.Entries) != 1 {
			return
		}
		r.append(m.Entries[0].Type, m.Entries[0].Data)
		r.bcastAppend()
	case MsgRead:
		if r.role != RoleLeader {
			return
		}
		r.queueRead(m.Context)
	}
}

func (r *Raft) hup() {
	if r.role == RoleLeader {
		return
	}
	r.startPreVote()
}

func (r *Raft) startPreVote() {
	if len(r.peers) == 1 {
		r.startElection()
		return
	}
	r.role = RolePreCandidate
	r.lead = 0
	r.electionElapsed = 0
	r.rollTimeout()
	r.yes = map[ID]bool{r.id: true}
	r.no = map[ID]bool{}
	lastIdx, lastTerm := r.log.lastIndex(), r.log.lastTerm()
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgPreVote,
			To:      id,
			Term:    r.term + 1,
			Index:   lastIdx,
			LogTerm: lastTerm,
		})
	}
}

func (r *Raft) startElection() {
	r.role = RoleCandidate
	r.lead = 0
	r.term++
	r.vote = r.id
	r.hsDirty = true
	r.electionElapsed = 0
	r.rollTimeout()
	r.yes = map[ID]bool{r.id: true}
	r.no = map[ID]bool{}
	r.reads = nil
	r.waitReads = nil
	if len(r.peers) == 1 {
		r.becomeLeader()
		return
	}
	lastIdx, lastTerm := r.log.lastIndex(), r.log.lastTerm()
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgVote,
			To:      id,
			Term:    r.term,
			Index:   lastIdx,
			LogTerm: lastTerm,
		})
	}
}

func (r *Raft) becomeLeader() {
	r.role = RoleLeader
	r.lead = r.id
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.ackedOnce = false
	r.reads = nil
	r.waitReads = nil
	last := r.log.lastIndex()
	for _, id := range r.peers {
		pr := r.prs[id]
		pr.snapTick = 0
		if id == r.id {
			pr.next = last + 1
			pr.match = last
			pr.live = true
		} else {
			pr.next = last + 1
			pr.match = 0
			pr.live = false
		}
	}
	// Paper §5.4.2: a no-op in the current term lets the leader commit
	// everything that precedes it once the no-op is on a quorum.
	r.append(EntryNop, nil)
	r.bcastAppend()
}

func (r *Raft) becomeFollower(term uint64, lead ID) {
	changed := r.role != RoleFollower || term > r.term
	r.role = RoleFollower
	r.lead = lead
	if term > r.term {
		r.term = term
		r.vote = 0
		r.hsDirty = true
	}
	r.reads = nil
	r.waitReads = nil
	if changed {
		r.electionElapsed = 0
		r.rollTimeout()
	}
}

func (r *Raft) heardLeaderRecently() bool {
	if r.role == RoleLeader {
		return true
	}
	return r.lead != 0 && r.electionElapsed < r.electionTimeout
}

func (r *Raft) handleVote(m Message, prevote bool) {
	if prevote && r.heardLeaderRecently() {
		r.sendVote(m, false, true)
		return
	}
	can := r.vote == 0 || r.vote == m.From
	if prevote {
		can = true
	}
	if can && r.log.isUpToDate(m.Index, m.LogTerm) {
		if !prevote {
			r.electionElapsed = 0
			if r.bugs.SkipPersistVote {
				// Leave votedFor unset so a second candidate in this term
				// can also be granted the vote.
			} else {
				r.vote = m.From
				r.hsDirty = true
			}
		}
		r.sendVote(m, true, prevote)
		return
	}
	r.sendVote(m, false, prevote)
}

func (r *Raft) sendVote(req Message, grant, prevote bool) {
	typ := MsgVoteResp
	if prevote {
		typ = MsgPreVoteResp
	}
	r.send(Message{
		Type:   typ,
		To:     req.From,
		Term:   r.term,
		Reject: !grant,
	})
}

func (r *Raft) tally(m Message, prevote bool) {
	want := RoleCandidate
	if prevote {
		want = RolePreCandidate
	}
	if r.role != want || m.Term != r.term {
		return
	}
	if m.Reject {
		r.no[m.From] = true
		delete(r.yes, m.From)
	} else {
		r.yes[m.From] = true
		delete(r.no, m.From)
	}
	yes, no := 0, 0
	for _, id := range r.peers {
		if r.yes[id] {
			yes++
		}
		if r.no[id] {
			no++
		}
	}
	if yes >= r.quorum() {
		if prevote {
			r.startElection()
		} else {
			r.becomeLeader()
		}
		return
	}
	if yes+(len(r.peers)-yes-no) < r.quorum() {
		r.becomeFollower(r.term, 0)
	}
}

func (r *Raft) handleAppend(m Message) {
	r.electionElapsed = 0
	if r.role != RoleFollower {
		r.becomeFollower(r.term, m.From)
	} else {
		r.lead = m.From
	}
	if m.Index < r.log.snapIndex {
		// Leader is probing behind our committed snapshot. Tell it that
		// prefix is present; do not report an uncommitted suffix as matched.
		r.commitTo(min(m.Commit, r.log.snapIndex))
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.snapIndex, Context: m.Context})
		return
	}
	newEnts, trunc, ok := r.log.appendFrom(m.Index, m.LogTerm, m.Entries)
	if !ok {
		hintTerm, hintIndex := r.log.conflictHint(m.Index)
		r.send(Message{
			Type:      MsgAppResp,
			To:        m.From,
			Reject:    true,
			Index:     m.Index,
			HintTerm:  hintTerm,
			HintIndex: hintIndex,
			Context:   m.Context,
		})
		return
	}
	if trunc > 0 {
		r.noteTrunc(trunc)
	}
	if len(newEnts) > 0 {
		r.unstable = append(r.unstable, cloneEntries(newEnts)...)
	}
	// Paper §5.3: commitIndex = min(leaderCommit, index of last new entry).
	// "Last new entry" is the end of this RPC, not a local suffix the leader
	// has not confirmed.
	lastNew := m.Index + uint64(len(m.Entries))
	r.commitTo(min(m.Commit, lastNew))
	r.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew, Context: m.Context})
}

func (r *Raft) noteTrunc(from uint64) {
	if from == 0 {
		return
	}
	if r.truncFrom == 0 || from < r.truncFrom {
		r.truncFrom = from
	}
	var keep []Entry
	for _, e := range r.unstable {
		if e.Index < from {
			keep = append(keep, e)
		}
	}
	r.unstable = keep
	var comm []Entry
	for _, e := range r.committed {
		if e.Index < from {
			comm = append(comm, e)
		}
	}
	r.committed = comm
	if r.queuedTo >= from {
		r.queuedTo = from - 1
	}
	// Applied entries stay applied. Rewinding into that prefix would emit
	// the same index twice after a conflicting suffix is appended.
	if r.queuedTo < r.applied {
		r.queuedTo = r.applied
	}
}

func (r *Raft) handleAppendResp(m Message) {
	if r.role != RoleLeader || m.Term != r.term {
		return
	}
	pr := r.prs[m.From]
	pr.live = true
	if r.quorumLive() {
		r.ackedOnce = true
	}
	r.ackReads(m.From, m.Context)
	if m.Reject {
		// Only a response to the append we most recently sent is actionable.
		// A hint that does not move next is ignored so a reject cannot spin.
		if m.Index == pr.next-1 {
			before := pr.next
			r.backoff(m.From, m)
			if pr.next < before {
				r.sendAppend(m.From)
			}
		}
		return
	}
	if m.Index > pr.match {
		pr.match = m.Index
		if pr.next < m.Index+1 {
			pr.next = m.Index + 1
		}
		r.maybeCommit()
		if pr.next <= r.log.lastIndex() {
			r.sendAppend(m.From)
		}
	}
}

func (r *Raft) backoff(id ID, m Message) {
	pr := r.prs[id]
	var next uint64
	if m.HintTerm == 0 {
		next = m.HintIndex
	} else if last := r.log.lastIndexOfTerm(m.HintTerm); last != 0 {
		next = last + 1
	} else {
		next = m.HintIndex
	}
	if next < pr.match+1 {
		next = pr.match + 1
	}
	if next == 0 {
		next = 1
	}
	// A hint that does not move backwards still has to probe one index
	// lower, otherwise a rejected prevIndex is sent again forever.
	// match is a lower bound: the follower acknowledged that prefix.
	if next >= pr.next && pr.next > pr.match+1 {
		next = pr.next - 1
	}
	if next < pr.match+1 {
		next = pr.match + 1
	}
	if next < pr.next {
		pr.next = next
	}
}

func (r *Raft) handleSnap(m Message) {
	if m.Snapshot == nil {
		return
	}
	r.electionElapsed = 0
	if r.role != RoleFollower {
		r.becomeFollower(r.term, m.From)
	} else {
		r.lead = m.From
	}
	snap := *m.Snapshot
	if snap.Index <= r.commit {
		r.send(Message{Type: MsgSnapResp, To: m.From, Index: r.commit, Context: m.Context})
		return
	}
	if t, ok := r.log.term(snap.Index); ok && t == snap.Term {
		r.commitTo(snap.Index)
		r.send(Message{Type: MsgSnapResp, To: m.From, Index: snap.Index, Context: m.Context})
		return
	}
	r.log.restore(snap)
	r.unstable = nil
	r.truncFrom = 0
	cp := r.log.snapshot()
	r.snapSave = &cp
	r.applySnap = &cp
	r.commit = snap.Index
	r.applied = snap.Index
	r.queuedTo = snap.Index
	r.hsDirty = true
	r.committed = nil
	for _, id := range r.peers {
		if r.prs[id].next < snap.Index+1 {
			r.prs[id].next = snap.Index + 1
		}
	}
	r.send(Message{Type: MsgSnapResp, To: m.From, Index: snap.Index, Context: m.Context})
}

func (r *Raft) handleSnapResp(m Message) {
	if r.role != RoleLeader || m.Term != r.term {
		return
	}
	pr := r.prs[m.From]
	pr.live = true
	pr.snapTick = 0
	if r.quorumLive() {
		r.ackedOnce = true
	}
	r.ackReads(m.From, m.Context)
	if m.Reject {
		return
	}
	if m.Index > pr.match {
		pr.match = m.Index
		if pr.next < m.Index+1 {
			pr.next = m.Index + 1
		}
		r.maybeCommit()
		if pr.next <= r.log.lastIndex() {
			r.sendAppend(m.From)
		}
	}
}

func (r *Raft) append(typ EntryType, data []byte) Entry {
	e := Entry{
		Term:  r.term,
		Index: r.log.lastIndex() + 1,
		Type:  typ,
		Data:  append([]byte(nil), data...),
	}
	r.log.append(e)
	r.unstable = append(r.unstable, e)
	r.prs[r.id].match = e.Index
	r.prs[r.id].next = e.Index + 1
	r.maybeCommit()
	return e
}

func (r *Raft) bcastAppend() {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *Raft) sendAppend(to ID) {
	pr := r.prs[to]
	if pr.next <= r.log.snapIndex {
		if pr.snapTick != 0 && r.ticks-pr.snapTick < r.heartbeatTick {
			return
		}
		r.sendSnap(to)
		return
	}
	prev := pr.next - 1
	term, ok := r.log.term(prev)
	if !ok {
		r.sendSnap(to)
		return
	}
	ents := r.log.slice(pr.next, r.appendLimit())
	r.send(Message{
		Type:    MsgApp,
		To:      to,
		Index:   prev,
		LogTerm: term,
		Entries: ents,
		Commit:  r.commit,
		Context: r.readSeq,
	})
}

func (r *Raft) sendSnap(to ID) {
	snap := r.log.snapshot()
	r.send(Message{
		Type:     MsgSnap,
		To:       to,
		Index:    snap.Index,
		LogTerm:  snap.Term,
		Snapshot: &snap,
		Context:  r.readSeq,
	})
	r.prs[to].snapTick = r.ticks
}

func (r *Raft) maybeCommit() {
	if r.role != RoleLeader {
		return
	}
	matches := make([]uint64, len(r.peers))
	for i, id := range r.peers {
		matches[i] = r.prs[id].match
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.quorum()-1]
	if n <= r.commit {
		return
	}
	term, ok := r.log.term(n)
	if !ok {
		return
	}
	// Paper §5.4.2 / Figure 8: a leader may commit an entry only when that
	// entry's term is the current term. Older entries ride along once a
	// current-term entry is committed.
	if term != r.term && !r.bugs.CommitOldTerm {
		return
	}
	r.commitTo(n)
}

func (r *Raft) commitTo(index uint64) {
	if index > r.log.lastIndex() {
		index = r.log.lastIndex()
	}
	if index > r.commit {
		r.commit = index
		r.hsDirty = true
		r.noteCommitted()
		r.releaseReads()
	}
}

func (r *Raft) noteCommitted() {
	for idx := r.queuedTo + 1; idx <= r.commit; idx++ {
		e, ok := r.log.entry(idx)
		if !ok {
			return
		}
		r.committed = append(r.committed, e)
		r.queuedTo = idx
	}
}

// committedInTerm reports whether this leader has committed an entry of its
// own term. Until then its commit index can trail entries that an earlier
// leader committed, so it is not a safe read index (dissertation §6.4).
func (r *Raft) committedInTerm() bool {
	t, ok := r.log.term(r.commit)
	return ok && t == r.term
}

func (r *Raft) queueRead(ctx uint64) {
	if !r.committedInTerm() {
		r.waitReads = append(r.waitReads, ctx)
		return
	}
	if r.queueReadQuiet(ctx) {
		r.bcastAppend()
	}
}

// queueReadQuiet records a read and reports whether it needs a heartbeat
// round to be confirmed.
func (r *Raft) queueReadQuiet(ctx uint64) bool {
	if r.leadLease && r.ackedOnce && r.quorumLive() && r.electionElapsed < r.electionTimeout {
		r.readStates = append(r.readStates, ReadState{Index: r.commit, Context: ctx})
		return false
	}
	if r.quorum() == 1 {
		r.readStates = append(r.readStates, ReadState{Index: r.commit, Context: ctx})
		return false
	}
	// A response only proves leadership at the time it was produced. The
	// sequence number ties each acknowledgement to a heartbeat sent after
	// the read arrived.
	r.readSeq++
	r.reads = append(r.reads, &readReq{
		ctx:   ctx,
		seq:   r.readSeq,
		index: r.commit,
		acks:  map[ID]bool{r.id: true},
	})
	return true
}

func (r *Raft) releaseReads() {
	if len(r.waitReads) == 0 || r.role != RoleLeader || !r.committedInTerm() {
		return
	}
	waiting := r.waitReads
	r.waitReads = nil
	bcast := false
	for _, ctx := range waiting {
		if r.queueReadQuiet(ctx) {
			bcast = true
		}
	}
	if bcast {
		r.bcastAppend()
	}
}

func (r *Raft) ackReads(from ID, seq uint64) {
	var keep []*readReq
	for _, req := range r.reads {
		if req.seq <= seq {
			req.acks[from] = true
		}
		if len(req.acks) >= r.quorum() {
			r.readStates = append(r.readStates, ReadState{Index: req.index, Context: req.ctx})
			continue
		}
		keep = append(keep, req)
	}
	r.reads = keep
}

func (r *Raft) quorumLive() bool {
	n := 0
	for _, id := range r.peers {
		if id == r.id || r.prs[id].live {
			n++
		}
	}
	return n >= r.quorum()
}

func (r *Raft) rejectStale(m Message) {
	switch m.Type {
	case MsgApp:
		r.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index})
	case MsgVote:
		r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
	case MsgPreVote:
		r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
	case MsgSnap:
		r.send(Message{Type: MsgSnapResp, To: m.From, Reject: true, Index: r.log.lastIndex()})
	}
}

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	if len(m.Entries) > 0 {
		m.Entries = cloneEntries(m.Entries)
	}
	if m.Snapshot != nil {
		s := *m.Snapshot
		s.Data = append([]byte(nil), m.Snapshot.Data...)
		m.Snapshot = &s
	}
	r.msgs = append(r.msgs, m)
}

func isResponse(t MsgType) bool {
	switch t {
	case MsgAppResp, MsgVoteResp, MsgPreVoteResp, MsgSnapResp:
		return true
	default:
		return false
	}
}

func cloneMsgs(in []Message) []Message {
	if len(in) == 0 {
		return nil
	}
	out := make([]Message, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].Entries = cloneEntries(in[i].Entries)
		if in[i].Snapshot != nil {
			s := *in[i].Snapshot
			s.Data = append([]byte(nil), in[i].Snapshot.Data...)
			out[i].Snapshot = &s
		}
	}
	return out
}
