package server

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/abood-lmao/faultline/internal/client"
	"github.com/abood-lmao/faultline/internal/raft"
)

type testLog struct{ t testing.TB }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Logf("%s", bytes.TrimSpace(p))
	return len(p), nil
}

type proc struct {
	id    raft.ID
	dir   string
	peers map[raft.ID]string
	snap  uint64
	log   testLog

	cancel context.CancelFunc
	done   chan error
	srv    *Server
}

func (p *proc) start(t *testing.T, ln net.Listener) {
	t.Helper()
	cfg := Config{
		ID:            p.id,
		Peers:         p.peers,
		DataDir:       p.dir,
		Tick:          15 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		SnapshotEvery: p.snap,
		Log:           p.log,
		Listener:      ln,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("node %d: %v", p.id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.srv = srv
	p.cancel = cancel
	p.done = make(chan error, 1)
	go func() { p.done <- srv.Serve(ctx) }()
}

func (p *proc) stop() {
	if p.cancel == nil {
		return
	}
	p.cancel()
	<-p.done
	p.cancel = nil
}

func cluster(t *testing.T, n int, snap uint64) ([]*proc, *client.Client) {
	t.Helper()
	peers := map[raft.ID]string{}
	lns := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		peers[raft.ID(i+1)] = ln.Addr().String()
	}
	procs := make([]*proc, n)
	for i := 0; i < n; i++ {
		procs[i] = &proc{
			id:    raft.ID(i + 1),
			dir:   t.TempDir(),
			peers: peers,
			snap:  snap,
			log:   testLog{t},
		}
	}
	t.Cleanup(func() {
		for _, p := range procs {
			p.stop()
		}
	})
	for i := 0; i < n; i++ {
		procs[i].start(t, lns[i])
	}
	parts := make([]string, n)
	for i := 0; i < n; i++ {
		parts[i] = fmt.Sprintf("%d=%s", i+1, peers[raft.ID(i+1)])
	}
	spec := parts[0]
	for _, part := range parts[1:] {
		spec += "," + part
	}
	c, err := client.Parse(spec)
	if err != nil {
		t.Fatal(err)
	}
	c.Timeout = 10 * time.Second
	return procs, c
}

func (p *proc) restart(t *testing.T) {
	t.Helper()
	p.stop()
	p.start(t, nil)
}

func leader(t *testing.T, c *client.Client) raft.ID {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	deadline := time.Now().Add(7 * time.Second)
	for time.Now().Before(deadline) {
		sts, err := c.Status(ctx)
		if err == nil {
			var id raft.ID
			n := 0
			for _, st := range sts {
				if st.Role == "leader" {
					id = st.ID
					n++
				}
			}
			if n == 1 && id != 0 {
				return id
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("cluster did not elect a single leader")
	return 0
}

func TestLeaderLossKeepsAcknowledgedWrites(t *testing.T) {
	procs, c := cluster(t, 3, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const nkeys = 20
	for i := 0; i < nkeys; i++ {
		key := fmt.Sprintf("k%d", i)
		val := fmt.Sprintf("v%d", i)
		if err := c.Put(ctx, key, val); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	ok, err := c.CAS(ctx, "k0", "v0", "v0b")
	if err != nil || !ok {
		t.Fatalf("cas ok=%v err=%v", ok, err)
	}
	ok, err = c.CAS(ctx, "k0", "v0", "nope")
	if err != nil || ok {
		t.Fatalf("second cas ok=%v err=%v", ok, err)
	}
	if found, err := c.Delete(ctx, "k1"); err != nil || !found {
		t.Fatalf("delete found=%v err=%v", found, err)
	}

	lead := leader(t, c)
	var victim *proc
	for _, p := range procs {
		if p.id == lead {
			victim = p
			break
		}
	}
	t.Logf("stopping leader %d", lead)
	victim.stop()

	got, found, err := c.Get(ctx, "k0")
	if err != nil || !found || got != "v0b" {
		t.Fatalf("k0 after leader loss: %q found=%v err=%v", got, found, err)
	}
	_, found, err = c.Get(ctx, "k1")
	if err != nil || found {
		t.Fatalf("k1 should be deleted: found=%v err=%v", found, err)
	}
	for i := 2; i < nkeys; i++ {
		key := fmt.Sprintf("k%d", i)
		got, found, err = c.Get(ctx, key)
		want := fmt.Sprintf("v%d", i)
		if err != nil || !found || got != want {
			t.Fatalf("%s after leader loss: %q found=%v err=%v", key, got, found, err)
		}
	}
	if err := c.Put(ctx, "after", "yes"); err != nil {
		t.Fatalf("put after failover: %v", err)
	}
	got, found, err = c.Get(ctx, "after")
	if err != nil || !found || got != "yes" {
		t.Fatalf("after failover: %q found=%v err=%v", got, found, err)
	}

	t.Logf("restarting node %d", victim.id)
	victim.restart(t)
	got, found, err = c.Get(ctx, "k0")
	if err != nil || !found || got != "v0b" {
		t.Fatalf("k0 after restart: %q found=%v err=%v", got, found, err)
	}
	got, found, err = c.Get(ctx, "after")
	if err != nil || !found || got != "yes" {
		t.Fatalf("after restart: %q found=%v err=%v", got, found, err)
	}
}

func TestFollowerRestartReplaysSnapshot(t *testing.T) {
	procs, c := cluster(t, 3, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 16; i++ {
		if err := c.Put(ctx, fmt.Sprintf("s%d", i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	lead := leader(t, c)
	var follower *proc
	for _, p := range procs {
		if p.id != lead {
			follower = p
			break
		}
	}
	follower.stop()
	if err := c.Put(ctx, "s-late", "y"); err != nil {
		t.Fatal(err)
	}
	follower.restart(t)
	deadline := time.Now().Add(8 * time.Second)
	for {
		got, found, err := c.Get(ctx, "s-late")
		if err == nil && found && got == "y" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower did not catch up: %q found=%v err=%v", got, found, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i := 0; i < 16; i++ {
		got, found, err := c.Get(ctx, fmt.Sprintf("s%d", i))
		if err != nil || !found || got != "x" {
			t.Fatalf("s%d: %q found=%v err=%v", i, got, found, err)
		}
	}
}
