// Package server runs one replica on a real network.
//
// The Raft state machine stays on a single goroutine. Connections only
// move bytes: inbound frames are handed to that goroutine, and the messages
// it emits are written by one goroutine per peer. Disk writes happen before
// those messages are queued, which is the same order the simulator uses.
package server

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/abood-lmao/faultline/internal/kv"
	"github.com/abood-lmao/faultline/internal/node"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/vfs"
	"github.com/abood-lmao/faultline/internal/wire"
)

// Config is one replica.
type Config struct {
	ID            raft.ID
	Peers         map[raft.ID]string
	DataDir       string
	Tick          time.Duration
	ElectionTick  int
	HeartbeatTick int
	SnapshotEvery uint64
	Log           io.Writer
	// Listener, if set, is used instead of dialing Peers[ID].
	// The server closes it when Serve returns.
	Listener net.Listener
}

// Server is one process's replica.
type Server struct {
	cfg  Config
	addr string
	ln   net.Listener
	n    *node.Node
	log  io.Writer

	inbox chan raft.Message
	calls chan *pending
	links map[raft.ID]*link

	cancel context.CancelFunc
	gate   gate

	errMu sync.Mutex
	err   error

	role string
}

type pending struct {
	once sync.Once
	ch   chan wire.Reply
	call wire.Call
}

func (p *pending) reply(r wire.Reply) {
	p.once.Do(func() { p.ch <- r })
}

type link struct {
	addr string
	ch   chan raft.Message
}

// New opens the log and listens. Serve runs the replica.
func New(cfg Config) (*Server, error) {
	if cfg.ID == 0 {
		return nil, errors.New("server: id is required")
	}
	addr, ok := cfg.Peers[cfg.ID]
	if !ok || addr == "" {
		return nil, fmt.Errorf("server: peers do not include %d", cfg.ID)
	}
	if cfg.DataDir == "" {
		return nil, errors.New("server: data directory is required")
	}
	if cfg.Tick <= 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 2
	}
	if cfg.Log == nil {
		cfg.Log = io.Discard
	}
	ids := make([]raft.ID, 0, len(cfg.Peers))
	for id, peer := range cfg.Peers {
		if id == 0 || peer == "" {
			return nil, fmt.Errorf("server: bad peer %d", id)
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)

	ln := cfg.Listener
	owned := false
	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("server: listen %s: %w", addr, err)
		}
		owned = true
	}
	src, err := newRand()
	if err != nil {
		if owned {
			ln.Close()
		}
		return nil, err
	}
	disk := vfs.Dir(cfg.DataDir)
	if err := disk.MkdirAll(); err != nil {
		if owned {
			ln.Close()
		}
		return nil, err
	}
	nd, err := node.Open(node.Config{
		ID:            cfg.ID,
		Peers:         ids,
		ElectionTick:  cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick,
		Rand:          src,
		FS:            disk,
		SnapshotEvery: cfg.SnapshotEvery,
	})
	if err != nil {
		if owned {
			ln.Close()
		}
		return nil, err
	}
	s := &Server{
		cfg:   cfg,
		addr:  ln.Addr().String(),
		ln:    ln,
		n:     nd,
		log:   cfg.Log,
		inbox: make(chan raft.Message, 256),
		calls: make(chan *pending, 64),
		links: map[raft.ID]*link{},
	}
	return s, nil
}

// Addr is the address clients and peers connect to.
func (s *Server) Addr() string { return s.addr }

// ID is this replica.
func (s *Server) ID() raft.ID { return s.cfg.ID }

// Serve blocks until ctx is cancelled or the replica fails.
// A cancellation is a clean stop and returns nil.
func (s *Server) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	defer func() {
		cancel()
		s.ln.Close()
		s.gate.Stop()
		s.n.Close()
	}()

	for id, addr := range s.cfg.Peers {
		if id == s.cfg.ID {
			continue
		}
		lk := &link{addr: addr, ch: make(chan raft.Message, 64)}
		s.links[id] = lk
		s.gate.Go(func() { lk.run(ctx) })
	}
	s.gate.Go(func() { s.accept(ctx) })
	s.gate.Go(func() { s.loop(ctx) })

	fmt.Fprintf(s.log, "node %d listening on %s\n", s.cfg.ID, s.addr)
	<-ctx.Done()

	s.errMu.Lock()
	err := s.err
	s.errMu.Unlock()
	if err != nil {
		return err
	}
	return nil
}

func (s *Server) fail(err error) {
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
		fmt.Fprintf(s.log, "node %d: %v\n", s.cfg.ID, err)
	}
	s.errMu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
}

func (s *Server) accept(ctx context.Context) {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		if !s.gate.Go(func() { s.conn(ctx, conn) }) {
			conn.Close()
		}
	}
}

func (s *Server) conn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	// ReadFrame blocks. Close the socket when the node stops, including
	// connections a peer has already replaced and will never write to again.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	for {
		if ctx.Err() != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		kind, payload, err := wire.ReadFrame(conn)
		if err != nil {
			return
		}
		switch kind {
		case wire.KindRaft:
			m, err := wire.DecodeMessage(payload)
			if err != nil {
				return
			}
			select {
			case s.inbox <- m:
			case <-ctx.Done():
				return
			}
		case wire.KindCall:
			s.rpc(ctx, conn, payload)
			return
		default:
			return
		}
	}
}

func (s *Server) rpc(ctx context.Context, conn net.Conn, payload []byte) {
	call, err := wire.DecodeCall(payload)
	if err != nil {
		return
	}
	p := &pending{ch: make(chan wire.Reply, 1), call: call}
	select {
	case s.calls <- p:
	case <-ctx.Done():
		return
	}
	timer := time.NewTimer(8 * time.Second)
	defer timer.Stop()
	select {
	case rep := <-p.ch:
		_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_ = wire.WriteFrame(conn, wire.KindReply, wire.EncodeReply(rep))
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (s *Server) loop(ctx context.Context) {
	s.flush()
	tick := time.NewTicker(s.cfg.Tick)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := s.n.Tick(); err != nil {
				s.fail(err)
				return
			}
			s.flush()
		case m := <-s.inbox:
			s.n.Step(m)
			s.flush()
		case p := <-s.calls:
			s.handle(p)
		}
	}
}

func (s *Server) flush() {
	msgs, err := s.n.Flush()
	if err != nil {
		s.fail(err)
		return
	}
	for _, m := range msgs {
		s.enqueue(m)
	}
	st := s.n.Status()
	if st.Role != s.role {
		s.role = st.Role
		if st.Role == raft.RoleLeader.String() {
			fmt.Fprintf(s.log, "node %d is leader of term %d\n", s.cfg.ID, st.Term)
		}
	}
}

func (s *Server) enqueue(m raft.Message) {
	lk := s.links[m.To]
	if lk == nil {
		return
	}
	select {
	case lk.ch <- m:
	default:
		select {
		case <-lk.ch:
		default:
		}
		select {
		case lk.ch <- m:
		default:
		}
	}
}

func (s *Server) handle(p *pending) {
	st := s.n.Status()
	switch p.call.Op {
	case wire.OpStatus:
		p.reply(statusReply(st))
		return
	case wire.OpGet:
		err := s.n.Read(p.call.Key, func(v string, found bool, err error) {
			if err != nil {
				p.reply(errReply(err, s.n.Status().Lead))
				return
			}
			p.reply(wire.Reply{Code: wire.CodeOK, Lead: s.n.Status().Lead, Value: v, Found: found})
		})
		if err != nil {
			p.reply(errReply(err, st.Lead))
			return
		}
		s.flush()
	case wire.OpPut, wire.OpDelete, wire.OpCAS:
		op := kv.OpPut
		switch p.call.Op {
		case wire.OpDelete:
			op = kv.OpDelete
		case wire.OpCAS:
			op = kv.OpCAS
		}
		cmd := kv.Command{
			Op: op, Key: p.call.Key, Value: p.call.Value, Old: p.call.Old,
			Client: p.call.Client, Seq: p.call.Seq,
		}
		err := s.n.Propose(cmd, func(res kv.Result, err error) {
			if err != nil {
				p.reply(errReply(err, s.n.Status().Lead))
				return
			}
			if res.Err != "" {
				p.reply(wire.Reply{Code: wire.CodeError, Err: res.Err, Lead: s.n.Status().Lead})
				return
			}
			p.reply(wire.Reply{
				Code: wire.CodeOK, Lead: s.n.Status().Lead,
				Value: res.Value, Found: res.Found, OK: res.OK,
			})
		})
		if err != nil {
			p.reply(errReply(err, st.Lead))
			return
		}
		s.flush()
	default:
		p.reply(wire.Reply{Code: wire.CodeError, Err: "unknown op"})
	}
}

func statusReply(st node.Status) wire.Reply {
	return wire.Reply{
		Code:      wire.CodeStatus,
		Lead:      st.Lead,
		ID:        st.ID,
		Role:      st.Role,
		Term:      st.Term,
		Commit:    st.Commit,
		Applied:   st.Applied,
		LastIndex: st.LastIndex,
		SnapIndex: st.SnapIndex,
	}
}

func errReply(err error, lead raft.ID) wire.Reply {
	if errors.Is(err, node.ErrNotLeader) || errors.Is(err, node.ErrLeaderChanged) {
		return wire.Reply{Code: wire.CodeNotLeader, Lead: lead, Err: err.Error()}
	}
	return wire.Reply{Code: wire.CodeError, Lead: lead, Err: err.Error()}
}

func (l *link) run(ctx context.Context) {
	var mu sync.Mutex
	var conn net.Conn
	closeConn := func() {
		mu.Lock()
		defer mu.Unlock()
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
	}
	stop := context.AfterFunc(ctx, closeConn)
	defer stop()
	defer closeConn()

	write := func(m raft.Message) bool {
		payload, err := wire.EncodeMessage(m)
		if err != nil {
			return false
		}
		for try := 0; try < 2; try++ {
			if ctx.Err() != nil {
				return false
			}
			mu.Lock()
			c := conn
			mu.Unlock()
			if c == nil {
				d := net.Dialer{Timeout: 500 * time.Millisecond}
				dialed, dialErr := d.DialContext(ctx, "tcp", l.addr)
				if dialErr != nil {
					return false
				}
				c = dialed
				mu.Lock()
				if conn != nil {
					_ = conn.Close()
				}
				conn = c
				mu.Unlock()
			}
			_ = c.SetWriteDeadline(time.Now().Add(time.Second))
			if err = wire.WriteFrame(c, wire.KindRaft, payload); err != nil {
				mu.Lock()
				if conn == c {
					_ = conn.Close()
					conn = nil
				}
				mu.Unlock()
				continue
			}
			return true
		}
		return false
	}
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-l.ch:
			write(m)
		}
	}
}

func newRand() (*mathrand.Rand, error) {
	var b [16]byte
	if _, err := cryptorand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("server: entropy: %w", err)
	}
	return mathrand.New(mathrand.NewPCG(
		binary.LittleEndian.Uint64(b[:8]),
		binary.LittleEndian.Uint64(b[8:]),
	)), nil
}

// gate starts goroutines and waits for them without racing Add against Wait.
type gate struct {
	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

func (g *gate) Go(fn func()) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		fn()
	}()
	return true
}

func (g *gate) Stop() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	g.wg.Wait()
}
