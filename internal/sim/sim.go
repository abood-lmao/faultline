// Package sim runs a whole cluster inside one goroutine on a virtual clock.
//
// Every source of nondeterminism (message delay, loss, duplication,
// partitions, crashes, torn disk writes, tick rates, client think time, and
// Raft's own election timeouts) comes from one PRNG seeded by Config.Seed,
// so a seed reproduces a run bit for bit. Run checks Raft's safety
// properties as it goes and the client history for linearizability at the
// end.
package sim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/abood-lmao/faultline/internal/check"
	"github.com/abood-lmao/faultline/internal/kv"
	"github.com/abood-lmao/faultline/internal/node"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
)

const (
	tickMs        = 10
	electionTick  = 10
	heartbeatTick = 2
	clientTimeout = 300
	retryDelay    = 5
)

// Config selects a run. Zero values are filled from the seed.
type Config struct {
	Seed uint64
	// Duration is the virtual milliseconds of faulty operation. Default 10s.
	Duration int64
	// Quiesce is the healed period at the end, used for the liveness check.
	// Default 3s.
	Quiesce int64
	Nodes   int
	Bugs    node.Bugs
	// BugName is recorded in the trace.
	BugName string
	// Trace keeps every event in memory for the viewer.
	Trace bool
	// Scenario, if set, runs that fixed schedule instead of the random one.
	// "figure8" is the paper's Figure 8.
	Scenario string
	// MaxMsg, if non-zero, overrides the per-seed append batch.
	MaxMsg int
	// MaxDelay, if non-zero, overrides the per-seed delivery delay cap.
	MaxDelay int64
	// Drop, if set, overrides the per-seed message drop rate.
	Drop *float64
}

// Params are the per-seed workload and fault settings. Varying them by
// seed, instead of fixing one fault mix, is swarm testing: some seeds hammer
// partitions, others crash nodes with torn writes, others run clean.
type Params struct {
	Nodes         int     `json:"nodes"`
	Clients       int     `json:"clients"`
	Keys          int     `json:"keys"`
	DropRate      float64 `json:"drop_rate"`
	DupRate       float64 `json:"dup_rate"`
	MaxDelay      int64   `json:"max_delay_ms"`
	SlowRate      float64 `json:"slow_rate"`
	FaultEvery    int64   `json:"fault_every_ms"`
	Partitions    bool    `json:"partitions"`
	Crashes       bool    `json:"crashes"`
	Pauses        bool    `json:"pauses"`
	Storms        bool    `json:"storms"`
	PowerLoss     bool    `json:"power_loss"`
	TornWrites    bool    `json:"torn_writes"`
	ClockSkew     float64 `json:"clock_skew"`
	MaxMsgEntries int     `json:"max_msg_entries"`
	SnapshotEvery uint64  `json:"snapshot_every"`
}

func pick[T any](r *rand.Rand, xs ...T) T { return xs[r.IntN(len(xs))] }

// ParamsFor derives the swarm settings for a seed.
func ParamsFor(seed uint64, nodes int) Params {
	r := rand.New(rand.NewPCG(seed, 0xfa17))
	p := Params{
		Nodes:         pick(r, 3, 3, 5),
		Clients:       2 + r.IntN(4),
		Keys:          1 + r.IntN(4),
		DropRate:      pick(r, 0, 0.01, 0.05, 0.15),
		DupRate:       pick(r, 0, 0.02, 0.1),
		MaxDelay:      pick[int64](r, 2, 10, 30),
		SlowRate:      pick(r, 0, 0.02, 0.1, 0.2),
		FaultEvery:    pick[int64](r, 100, 300, 800, 2000),
		Partitions:    r.IntN(10) < 7,
		Crashes:       r.IntN(10) < 7,
		Pauses:        r.IntN(10) < 6,
		Storms:        r.IntN(10) < 5,
		PowerLoss:     r.IntN(10) < 3,
		TornWrites:    r.IntN(2) == 0,
		ClockSkew:     pick(r, 0, 0.1, 0.3),
		MaxMsgEntries: pick(r, 1, 2, 4, 32),
		SnapshotEvery: pick[uint64](r, 0, 4, 16, 64),
	}
	if nodes > 0 {
		p.Nodes = nodes
	}
	return p
}

// Violation is the first broken property.
type Violation struct {
	Check  string `json:"check"`
	T      int64  `json:"t"`
	Detail string `json:"detail"`
}

func (v *Violation) Error() string {
	return fmt.Sprintf("%s at t=%dms: %s", v.Check, v.T, v.Detail)
}

// Summary is the outcome of one run.
type Summary struct {
	Seed        uint64     `json:"seed"`
	OK          bool       `json:"ok"`
	Violation   *Violation `json:"violation,omitempty"`
	Fingerprint string     `json:"fingerprint"`
	Events      int        `json:"events"`
	Ops         int        `json:"ops"`
	Unknown     int        `json:"unknown"`
	Messages    int        `json:"messages"`
	Dropped     int        `json:"dropped"`
	Crashes     int        `json:"crashes"`
	Pauses      int        `json:"pauses"`
	Storms      int        `json:"storms"`
	Partitions  int        `json:"partitions"`
	TornBytes   int64      `json:"torn_bytes"`
	Leaders     int        `json:"leaders"`
	Commit      uint64     `json:"commit"`
	Params      Params     `json:"params"`
}

type evKind uint8

const (
	evTick evKind = iota
	evDeliver
	evRequest
	evResponse
	evClientSend
	evClientTimeout
	evFault
	evRestart
	evQuiesce
)

type event struct {
	at      int64
	seq     uint64
	kind    evKind
	node    raft.ID
	inc     int
	msg     raft.Message
	req     *request
	resp    *response
	client  int
	attempt int
}

type queue []*event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *queue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type request struct {
	client  int
	op      int
	attempt int
	to      raft.ID
	cmd     kv.Command
}

type response struct {
	client  int
	op      int
	attempt int
	from    raft.ID
	res     kv.Result
	err     error
	lead    raft.ID
}

type simNode struct {
	id        raft.ID
	disk      *vfs.Mem
	n         *node.Node
	inc       int
	tickEvery int64
	applied   uint64
	last      node.Status
	leaderIn  uint64
	// pausedUntil freezes the process: no ticks, no message handling, but
	// memory is kept. When it resumes it still believes whatever it believed
	// before, which is how stale leaders appear in real clusters.
	pausedUntil int64
}

type client struct {
	id      int
	seq     uint64
	cur     *check.Op
	cmd     kv.Command
	attempt int
	target  raft.ID
	lastVal map[string]string
	puts    int
	done    int
	quiet   int
}

type sim struct {
	cfg     Config
	p       Params
	rng     *rand.Rand
	q       queue
	seq     uint64
	now     int64
	end     int64
	clock   int64
	ids     []raft.ID
	nodes   map[raft.ID]*simNode
	clients []*client
	blocked map[[2]raft.ID]bool
	// stormUntil adds a large extra delay to every message sent before it,
	// so responses from one term routinely arrive in the next.
	stormUntil int64
	// partitionUntil is the earliest virtual time a partition may be
	// replaced or healed. Flapping the cut every fault hides the case
	// where one server keeps a conflicting log entry while the others
	// move on (paper Figure 8).
	partitionUntil int64
	rec            *recorder
	sum            Summary
	viol           *Violation
	history        []check.Op

	quiescing bool
	leaders   map[uint64]raft.ID
	committed map[uint64]raft.Entry
	// commitTerm is the term of the leader that first got this index applied.
	// A leader of term T must hold every entry committed in a term below T.
	// Entries committed later, in a higher term, are not its responsibility:
	// a paused candidate can win an old election after the cluster has moved on.
	commitTerm map[uint64]uint64
	maxCommit  uint64
}

// Run executes one seed.
func Run(cfg Config) (*Summary, *Trace) {
	if cfg.Scenario == "figure8" {
		return runFigure8(cfg)
	}
	if cfg.Duration == 0 {
		cfg.Duration = 10_000
	}
	if cfg.Quiesce == 0 {
		cfg.Quiesce = 3_000
	}
	p := ParamsFor(cfg.Seed, cfg.Nodes)
	if cfg.MaxMsg > 0 {
		p.MaxMsgEntries = cfg.MaxMsg
	}
	if cfg.MaxDelay > 0 {
		p.MaxDelay = cfg.MaxDelay
	}
	if cfg.Drop != nil {
		p.DropRate = *cfg.Drop
	}
	s := &sim{
		cfg:        cfg,
		p:          p,
		rng:        rand.New(rand.NewPCG(cfg.Seed, 0x5eed)),
		nodes:      map[raft.ID]*simNode{},
		blocked:    map[[2]raft.ID]bool{},
		rec:        newRecorder(cfg.Trace),
		leaders:    map[uint64]raft.ID{},
		committed:  map[uint64]raft.Entry{},
		commitTerm: map[uint64]uint64{},
	}
	s.end = cfg.Duration + cfg.Quiesce
	s.sum.Seed = cfg.Seed
	s.run()

	s.sum.Params = s.p
	s.sum.Fingerprint = fmt.Sprintf("%016x", s.rec.h.Sum64())
	s.sum.OK = s.viol == nil
	s.sum.Violation = s.viol
	s.sum.Leaders = len(s.leaders)
	s.sum.Commit = s.maxCommit
	var tr *Trace
	if cfg.Trace {
		nodes := make([]uint64, len(s.ids))
		for i, id := range s.ids {
			nodes[i] = uint64(id)
		}
		sum := s.sum
		tr = &Trace{
			Seed:     cfg.Seed,
			Nodes:    nodes,
			Clients:  s.p.Clients,
			Duration: cfg.Duration,
			End:      s.now,
			Params:   s.p,
			Bug:      cfg.BugName,
			Events:   s.rec.events,
			Result:   &sum,
		}
	}
	return &s.sum, tr
}

func (s *sim) push(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.q, e)
}

func (s *sim) at(delay int64, e *event) {
	e.at = s.now + delay
	s.push(e)
}

func (s *sim) tick() int64 {
	s.clock++
	return s.clock
}

func (s *sim) fail(check, format string, args ...any) {
	if s.viol != nil {
		return
	}
	s.viol = &Violation{Check: check, T: s.now, Detail: fmt.Sprintf(format, args...)}
	s.rec.add(Event{T: s.now, Kind: EvViolation, Check: check, Detail: s.viol.Detail})
}

func (s *sim) run() {
	for i := 1; i <= s.p.Nodes; i++ {
		s.ids = append(s.ids, raft.ID(i))
	}
	for _, id := range s.ids {
		s.nodes[id] = &simNode{id: id, disk: vfs.NewMem()}
		s.start(s.nodes[id])
	}
	for i := 0; i < s.p.Clients; i++ {
		c := &client{id: i, target: s.ids[s.rng.IntN(len(s.ids))], lastVal: map[string]string{}}
		s.clients = append(s.clients, c)
		s.at(int64(s.rng.IntN(50)), &event{kind: evClientSend, client: i})
	}
	if s.p.Partitions || s.p.Crashes || s.p.PowerLoss || s.p.Pauses || s.p.Storms {
		s.at(s.faultGap(), &event{kind: evFault})
	}
	s.at(s.cfg.Duration, &event{kind: evQuiesce})

	for s.q.Len() > 0 && s.viol == nil {
		e := heap.Pop(&s.q).(*event)
		if e.at > s.end {
			break
		}
		s.now = e.at
		s.handle(e)
		s.sum.Events++
		if s.sum.Events%256 == 0 {
			s.checkLogMatching()
		}
	}
	if s.viol != nil {
		return
	}
	s.now = s.end
	s.checkLogMatching()
	s.finishHistory()
	for _, c := range s.clients {
		if c.quiet == 0 && s.viol == nil {
			s.fail("liveness", "client %d completed no operation in the %dms after faults stopped", c.id, s.cfg.Quiesce)
		}
	}
}

func (s *sim) handle(e *event) {
	switch e.kind {
	case evTick:
		nd := s.nodes[e.node]
		if nd.n == nil || nd.inc != e.inc {
			return
		}
		if s.deferPaused(nd, e) {
			return
		}
		if err := nd.n.Tick(); err != nil {
			s.fail("node-error", "%v", err)
			return
		}
		s.flush(nd)
		s.at(nd.tickEvery, &event{kind: evTick, node: nd.id, inc: nd.inc})
	case evDeliver:
		nd := s.nodes[e.msg.To]
		if nd.n == nil || s.deferPaused(nd, e) {
			return
		}
		nd.n.Step(e.msg)
		s.flush(nd)
	case evRequest:
		if s.deferPaused(s.nodes[e.req.to], e) {
			return
		}
		s.serve(e.req)
	case evResponse:
		s.receive(e.resp)
	case evClientSend:
		s.clientSend(s.clients[e.client])
	case evClientTimeout:
		c := s.clients[e.client]
		if c.cur != nil && c.attempt == e.attempt {
			c.attempt++
			c.target = s.ids[s.rng.IntN(len(s.ids))]
			s.clientSend(c)
		}
	case evFault:
		if s.quiescing {
			return
		}
		s.fault()
		s.at(s.faultGap(), &event{kind: evFault})
	case evRestart:
		nd := s.nodes[e.node]
		if nd.n == nil && nd.inc == e.inc {
			s.start(nd)
		}
	case evQuiesce:
		s.quiescing = true
		s.stormUntil = 0
		for _, nd := range s.nodes {
			// A paused process would stay frozen while we judge liveness.
			// Wake it; ticks already queued still fire on their own.
			if nd.pausedUntil > s.now {
				nd.pausedUntil = s.now
			}
		}
		s.rec.add(Event{T: s.now, Kind: EvQuiesce})
		if len(s.blocked) > 0 {
			s.heal()
		}
		for _, id := range s.ids {
			if nd := s.nodes[id]; nd.n == nil {
				s.start(nd)
			}
		}
	}
}

// deferPaused requeues an event for a paused node at the moment it resumes.
// Requeued events keep their relative order because the queue breaks ties
// by insertion sequence.
func (s *sim) deferPaused(nd *simNode, e *event) bool {
	if s.now >= nd.pausedUntil {
		return false
	}
	e.at = nd.pausedUntil
	s.push(e)
	return true
}

func (s *sim) pause(nd *simNode) {
	if nd.n == nil || s.now < nd.pausedUntil {
		return
	}
	// Short enough that a paused server can wake while a delayed message
	// from the previous term is still in flight.
	nd.pausedUntil = s.now + 40 + s.rng.Int64N(350)
	s.sum.Pauses++
	s.rec.add(Event{T: s.now, Kind: EvPause, Node: uint64(nd.id), At: nd.pausedUntil})
}

func (s *sim) storm() {
	s.stormUntil = s.now + 200 + s.rng.Int64N(1500)
	s.sum.Storms++
	s.rec.add(Event{T: s.now, Kind: EvStorm, At: s.stormUntil})
}

func (s *sim) start(nd *simNode) {
	nd.pausedUntil = 0
	skew := 1 + s.p.ClockSkew*(2*s.rng.Float64()-1)
	nd.tickEvery = max(int64(float64(tickMs)*skew+0.5), 5)
	nd.inc++
	n, err := node.Open(node.Config{
		ID:            nd.id,
		Peers:         s.ids,
		ElectionTick:  electionTick,
		HeartbeatTick: heartbeatTick,
		Rand:          rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		FS:            nd.disk,
		SnapshotEvery: s.p.SnapshotEvery,
		RewriteBytes:  16 << 10,
		MaxMsgEntries: s.p.MaxMsgEntries,
		Bugs:          s.cfg.Bugs,
		OnApply:       func(e raft.Entry) { s.onApply(nd, e) },
	})
	if err != nil {
		s.fail("recovery", "node %d failed to restart: %v", nd.id, err)
		return
	}
	nd.n = n
	nd.applied = n.Status().Applied
	nd.last = node.Status{}
	if nd.inc > 1 {
		s.sum.TornBytes += n.TornBytes()
		s.rec.add(Event{T: s.now, Kind: EvRestart, Node: uint64(nd.id), Torn: n.TornBytes()})
	}
	s.flush(nd)
	s.at(int64(s.rng.IntN(int(nd.tickEvery)))+1, &event{kind: evTick, node: nd.id, inc: nd.inc})
}

func (s *sim) crash(nd *simNode) {
	if nd.n == nil {
		return
	}
	nd.inc++
	nd.n.Close()
	nd.n = nil
	nd.disk.Crash(s.rng, s.p.TornWrites)
	s.sum.Crashes++
	s.rec.add(Event{T: s.now, Kind: EvCrash, Node: uint64(nd.id)})
	// A restart that waits longer than a one-way delay hides Figure 8:
	// the current-term no-op arrives everywhere before the server that
	// holds the conflicting entry can campaign.
	s.at(20+s.rng.Int64N(280), &event{kind: evRestart, node: nd.id, inc: nd.inc})
}

func (s *sim) flush(nd *simNode) {
	msgs, err := nd.n.Flush()
	if err != nil {
		s.fail("node-error", "%v", err)
		return
	}
	for _, m := range msgs {
		s.send(m)
	}
	s.observe(nd)
}

func (s *sim) delay() int64 {
	// After faults stop, delivery is prompt and reliable so the liveness
	// check measures the cluster rather than the fault schedule.
	if s.quiescing {
		return 1
	}
	d := 1 + s.rng.Int64N(s.p.MaxDelay)
	if s.p.SlowRate > 0 && s.rng.Float64() < s.p.SlowRate {
		d += s.rng.Int64N(10*s.p.MaxDelay + 50)
	}
	if s.now < s.stormUntil {
		d += s.rng.Int64N(400)
	}
	return d
}

func (s *sim) lost(from, to raft.ID) bool {
	if s.quiescing {
		return false
	}
	return s.blocked[[2]raft.ID{from, to}] || (s.p.DropRate > 0 && s.rng.Float64() < s.p.DropRate)
}

func (s *sim) send(m raft.Message) {
	s.sum.Messages++
	copies := 1
	if !s.quiescing && s.p.DupRate > 0 && s.rng.Float64() < s.p.DupRate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		s.emit(m, 0)
	}
	// One message in a hundred also arrives hundreds of milliseconds late.
	// A correct server ignores it once its term has moved on. A server that
	// treats the old response as current does not, which is the stale-response
	// canary.
	if !s.quiescing && s.rng.Float64() < 0.01 {
		s.sum.Messages++
		s.emit(m, 200+s.rng.Int64N(800))
	}
}

func (s *sim) emit(m raft.Message, extra int64) {
	drop := s.lost(m.From, m.To)
	d := s.delay() + extra
	s.rec.add(Event{
		T: s.now, Kind: EvMsg, From: uint64(m.From), To: uint64(m.To),
		Type: string(m.Type), Term: m.Term, At: s.now + d, Drop: drop, Entries: len(m.Entries),
	})
	if drop {
		s.sum.Dropped++
		return
	}
	s.at(d, &event{kind: evDeliver, msg: m})
}

func (s *sim) observe(nd *simNode) {
	st := nd.n.Status()
	if st.Role != nd.last.Role || st.Term != nd.last.Term || st.Commit != nd.last.Commit || st.Lead != nd.last.Lead {
		s.rec.add(Event{
			T: s.now, Kind: EvState, Node: uint64(nd.id), Role: st.Role,
			Term: st.Term, Commit: st.Commit, Lead: uint64(st.Lead), Last: st.LastIndex,
		})
	}
	nd.last = st
	if st.Role != raft.RoleLeader.String() {
		return
	}
	if prev, ok := s.leaders[st.Term]; ok && prev != nd.id {
		s.fail("election-safety", "nodes %d and %d are both leader in term %d", prev, nd.id, st.Term)
		return
	}
	s.leaders[st.Term] = nd.id
	if nd.leaderIn != st.Term {
		nd.leaderIn = st.Term
		s.checkLeaderCompleteness(nd)
	}
}

func (s *sim) onApply(nd *simNode, e raft.Entry) {
	if e.Index <= nd.applied {
		s.fail("apply-order", "node %d applied index %d after %d", nd.id, e.Index, nd.applied)
		return
	}
	nd.applied = e.Index
	if prev, ok := s.committed[e.Index]; ok {
		if prev.Term != e.Term || prev.Type != e.Type || string(prev.Data) != string(e.Data) {
			s.fail("state-machine-safety", "index %d applied as term %d %q and as term %d %q (node %d)",
				e.Index, prev.Term, prev.Data, e.Term, e.Data, nd.id)
		}
		return
	}
	s.committed[e.Index] = raft.Entry{Index: e.Index, Term: e.Term, Type: e.Type, Data: append([]byte(nil), e.Data...)}
	s.commitTerm[e.Index] = nd.n.Raft().Term()
	s.maxCommit = max(s.maxCommit, e.Index)
}

// checkLeaderCompleteness: a leader of term T has every entry committed in
// a term below T (paper §5.4, Leader Completeness). Entries committed in
// T or later are not required. A candidate can be paused with a quorum of
// votes already in flight, resume, and only then learn that it won, after
// a higher term has committed a longer log.
func (s *sim) checkLeaderCompleteness(nd *simNode) {
	r := nd.n.Raft()
	leadTerm := r.Term()
	snap := r.SnapIndex()
	for idx := uint64(1); idx <= s.maxCommit; idx++ {
		ct, ok := s.commitTerm[idx]
		if !ok || ct >= leadTerm {
			continue
		}
		if idx > r.LastIndex() {
			s.fail("leader-completeness", "node %d leads term %d with last index %d, but index %d was committed in term %d",
				nd.id, leadTerm, r.LastIndex(), idx, ct)
			return
		}
		if idx <= snap {
			continue
		}
		c, ok := s.committed[idx]
		if !ok {
			continue
		}
		got, ok := r.LogTerm(idx)
		if !ok || got != c.Term {
			s.fail("leader-completeness", "node %d leads term %d with index %d term %d, but term %d was committed there in term %d",
				nd.id, leadTerm, idx, got, c.Term, ct)
			return
		}
	}
}

// checkLogMatching: if two logs agree on the term at some index, they
// agree on every earlier index (paper §5.3, Log Matching).
func (s *sim) checkLogMatching() {
	for i, a := range s.ids {
		na := s.nodes[a]
		if na.n == nil {
			continue
		}
		for _, b := range s.ids[i+1:] {
			nb := s.nodes[b]
			if nb.n == nil {
				continue
			}
			ra, rb := na.n.Raft(), nb.n.Raft()
			lo := max(ra.SnapIndex(), rb.SnapIndex()) + 1
			hi := min(ra.LastIndex(), rb.LastIndex())
			match := uint64(0)
			for idx := hi; idx >= lo && idx > 0; idx-- {
				ta, _ := ra.LogTerm(idx)
				tb, _ := rb.LogTerm(idx)
				if ta == tb {
					match = idx
					break
				}
			}
			for idx := lo; idx < match; idx++ {
				ta, _ := ra.LogTerm(idx)
				tb, _ := rb.LogTerm(idx)
				if ta != tb {
					s.fail("log-matching", "nodes %d and %d agree at index %d but differ at %d (terms %d, %d)",
						a, b, match, idx, ta, tb)
					return
				}
			}
		}
	}
}

func (s *sim) faultGap() int64 {
	return s.p.FaultEvery/2 + s.rng.Int64N(s.p.FaultEvery)
}

// leader returns the up node that believes it leads the highest term.
func (s *sim) leader() *simNode {
	var best *simNode
	for _, nd := range s.upNodes() {
		if nd.n.Raft().Role() == raft.RoleLeader && (best == nil || nd.n.Raft().Term() > best.n.Raft().Term()) {
			best = nd
		}
	}
	return best
}

func (s *sim) upNodes() []*simNode {
	var up []*simNode
	for _, id := range s.ids {
		if s.nodes[id].n != nil {
			up = append(up, s.nodes[id])
		}
	}
	return up
}

func (s *sim) fault() {
	var choices []string
	if s.p.Crashes && len(s.upNodes()) > 0 {
		choices = append(choices, "crash", "crash", "crash-leader", "crash-leader")
	}
	// A partition stays up long enough for an election and a round of
	// replication on each side. Replacing it immediately would heal the
	// cut before either side could commit.
	holdPartition := len(s.blocked) > 0 && s.now < s.partitionUntil
	if s.p.Partitions && !holdPartition {
		choices = append(choices, "isolate", "isolate-leader", "split", "oneway", "heal", "heal")
	}
	if s.p.PowerLoss {
		choices = append(choices, "power")
	}
	if s.p.Pauses {
		choices = append(choices, "pause", "pause-leader", "pause-leader")
	}
	if s.p.Storms {
		choices = append(choices, "storm")
	}
	if len(choices) == 0 {
		return
	}
	switch c := pick(s.rng, choices...); c {
	case "crash":
		up := s.upNodes()
		s.crash(up[s.rng.IntN(len(up))])
	case "crash-leader":
		// Leader failures are where most Raft bugs live: an election, a
		// half-replicated suffix, and a new leader deciding what survives.
		if nd := s.leader(); nd != nil {
			s.crash(nd)
		}
	case "power":
		for _, nd := range s.upNodes() {
			s.crash(nd)
		}
	case "pause":
		if up := s.upNodes(); len(up) > 0 {
			s.pause(up[s.rng.IntN(len(up))])
		}
	case "pause-leader":
		if nd := s.leader(); nd != nil {
			s.pause(nd)
		}
	case "storm":
		s.storm()
	case "heal":
		if len(s.blocked) > 0 {
			s.heal()
		}
	default:
		s.partition(c)
	}
}

func (s *sim) partition(kind string) {
	s.blocked = map[[2]raft.ID]bool{}
	perm := slices.Clone(s.ids)
	s.rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
	if kind == "isolate-leader" {
		kind = "isolate"
		if nd := s.leader(); nd != nil {
			i := slices.Index(perm, nd.id)
			perm[0], perm[i] = perm[i], perm[0]
		}
	}
	switch kind {
	case "isolate":
		for _, o := range perm[1:] {
			s.blocked[[2]raft.ID{perm[0], o}] = true
			s.blocked[[2]raft.ID{o, perm[0]}] = true
		}
	case "split":
		k := 1 + s.rng.IntN(len(perm)-1)
		for _, a := range perm[:k] {
			for _, b := range perm[k:] {
				s.blocked[[2]raft.ID{a, b}] = true
				s.blocked[[2]raft.ID{b, a}] = true
			}
		}
	case "oneway":
		// The victim can send but hears nothing back: an asymmetric link
		// failure, such as a misconfigured firewall.
		for _, o := range perm[1:] {
			s.blocked[[2]raft.ID{o, perm[0]}] = true
		}
	}
	s.partitionUntil = s.now + 500 + s.rng.Int64N(1500)
	s.sum.Partitions++
	s.rec.add(Event{T: s.now, Kind: EvPartition, Blocked: s.blockedList()})
}

func (s *sim) heal() {
	s.blocked = map[[2]raft.ID]bool{}
	s.partitionUntil = 0
	s.rec.add(Event{T: s.now, Kind: EvHeal})
}

func (s *sim) blockedList() [][2]uint64 {
	var out [][2]uint64
	for k := range s.blocked {
		out = append(out, [2]uint64{uint64(k[0]), uint64(k[1])})
	}
	slices.SortFunc(out, func(a, b [2]uint64) int {
		if a[0] != b[0] {
			return int(a[0]) - int(b[0])
		}
		return int(a[1]) - int(b[1])
	})
	return out
}

func (s *sim) newOp(c *client) {
	key := fmt.Sprintf("k%d", s.rng.IntN(s.p.Keys))
	op := &check.Op{Client: c.id, Key: key}
	cmd := kv.Command{Key: key, Client: uint64(c.id) + 1}
	switch r := s.rng.IntN(100); {
	case r < 35:
		op.Kind, cmd.Op = check.Get, kv.OpGet
	case r < 65:
		c.puts++
		op.Kind, cmd.Op = check.Put, kv.OpPut
		op.Value = fmt.Sprintf("%d.%d", c.id, c.puts)
	case r < 75:
		op.Kind, cmd.Op = check.Delete, kv.OpDelete
	default:
		c.puts++
		op.Kind, cmd.Op = check.CAS, kv.OpCAS
		op.Old = c.lastVal[key]
		if s.rng.IntN(4) == 0 || op.Old == "" {
			op.Old = fmt.Sprintf("%d.%d", s.rng.IntN(s.p.Clients), s.rng.IntN(c.puts)+1)
		}
		op.Value = fmt.Sprintf("%d.%d", c.id, c.puts)
	}
	cmd.Value, cmd.Old = op.Value, op.Old
	if cmd.Op != kv.OpGet {
		c.seq++
		cmd.Seq = c.seq
	}
	op.Call = s.tick()
	c.cur, c.cmd = op, cmd
	s.rec.add(Event{T: s.now, Kind: EvCall, Client: c.id, Op: op.Kind.String(), Key: key, Value: op.Value})
}

func (s *sim) clientSend(c *client) {
	if c.cur == nil {
		s.newOp(c)
	}
	req := &request{client: c.id, op: c.done, attempt: c.attempt, to: c.target, cmd: c.cmd}
	if s.quiescing || s.p.DropRate == 0 || s.rng.Float64() >= s.p.DropRate {
		s.at(s.delay(), &event{kind: evRequest, req: req})
	}
	s.at(clientTimeout, &event{kind: evClientTimeout, client: c.id, attempt: c.attempt})
}

func (s *sim) serve(req *request) {
	nd := s.nodes[req.to]
	if nd.n == nil {
		return
	}
	inc := nd.inc
	reply := func(resp *response) {
		if nd.inc != inc || nd.n == nil {
			return
		}
		resp.client, resp.op, resp.attempt, resp.from = req.client, req.op, req.attempt, nd.id
		resp.lead = nd.n.Status().Lead
		if s.quiescing || s.p.DropRate == 0 || s.rng.Float64() >= s.p.DropRate {
			s.at(s.delay(), &event{kind: evResponse, resp: resp})
		}
	}
	var err error
	if req.cmd.Op == kv.OpGet {
		err = nd.n.Read(req.cmd.Key, func(v string, found bool, err error) {
			reply(&response{res: kv.Result{Value: v, Found: found}, err: err})
		})
	} else {
		err = nd.n.Propose(req.cmd, func(res kv.Result, err error) {
			reply(&response{res: res, err: err})
		})
	}
	if err != nil {
		reply(&response{err: err})
		return
	}
	s.flush(nd)
}

func (s *sim) receive(resp *response) {
	c := s.clients[resp.client]
	if c.cur == nil || resp.op != c.done {
		return
	}
	// A success for an earlier attempt of the same operation is a real
	// answer: retries share the session sequence number, so the write ran
	// once. Dropping it would livelock a client whose round trips are
	// slower than its timeout.
	if resp.err != nil {
		if resp.attempt != c.attempt {
			return
		}
		c.attempt++
		if resp.lead != 0 && resp.lead != resp.from {
			c.target = resp.lead
		} else {
			c.target = s.ids[s.rng.IntN(len(s.ids))]
		}
		s.at(retryDelay, &event{kind: evClientSend, client: c.id})
		return
	}
	if resp.res.Err != "" {
		s.fail("session", "client %d seq %d: %s", c.id, c.cmd.Seq, resp.res.Err)
		return
	}
	op := c.cur
	op.Return = s.tick()
	switch op.Kind {
	case check.Get:
		op.OutValue, op.OutFound = resp.res.Value, resp.res.Found
		if op.OutFound {
			c.lastVal[op.Key] = op.OutValue
		} else {
			delete(c.lastVal, op.Key)
		}
	case check.Put:
		c.lastVal[op.Key] = op.Value
	case check.Delete:
		op.OutFound = resp.res.Found
		delete(c.lastVal, op.Key)
	case check.CAS:
		op.OutOK = resp.res.OK
		if resp.res.Found {
			c.lastVal[op.Key] = resp.res.Value
		}
	}
	s.history = append(s.history, *op)
	s.rec.add(Event{T: s.now, Kind: EvReturn, Client: c.id, Op: op.Kind.String(), Key: op.Key, Result: resultText(op)})
	c.cur = nil
	c.attempt++
	c.done++
	if s.quiescing {
		c.quiet++
	}
	s.at(int64(s.rng.IntN(20)), &event{kind: evClientSend, client: c.id})
}

func resultText(op *check.Op) string {
	switch op.Kind {
	case check.Get:
		if !op.OutFound {
			return "missing"
		}
		return op.OutValue
	case check.Delete:
		return fmt.Sprintf("found=%v", op.OutFound)
	case check.CAS:
		return fmt.Sprintf("ok=%v", op.OutOK)
	default:
		return "ok"
	}
}

func (s *sim) finishHistory() {
	for _, c := range s.clients {
		if c.cur != nil && c.cur.Kind != check.Get {
			op := *c.cur
			op.Unknown = true
			s.history = append(s.history, op)
			s.sum.Unknown++
		}
	}
	s.sum.Ops = len(s.history)
	res := check.Check(s.history)
	switch {
	case res.Undecided:
		s.fail("linearizability", "checker budget exhausted on key %s", res.Key)
	case !res.OK:
		s.fail("linearizability", "%s", strings.TrimSpace(res.Explain()))
	}
}
