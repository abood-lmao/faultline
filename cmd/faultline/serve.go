package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/abood-lmao/faultline/internal/client"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/server"
)

// newServeContext is replaced by tests that need to stop a server.
var newServeContext = func() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func runServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	id := fs.Uint64("id", 0, "this replica's id")
	cluster := fs.String("cluster", "", "replicas as ID=HOST:PORT, including this one")
	data := fs.String("data", "", "directory for the log and snapshot")
	tick := fs.Duration("tick", 50*time.Millisecond, "duration of one Raft tick")
	election := fs.Int("election-tick", 10, "base election timeout, in ticks")
	heartbeat := fs.Int("heartbeat-tick", 2, "heartbeat interval, in ticks")
	snap := fs.Uint64("snapshot-every", 1024, "applied entries between snapshots (0 disables)")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "serve: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *id == 0 {
		fmt.Fprintln(stderr, "serve: --id is required")
		return 2
	}
	if *data == "" {
		fmt.Fprintln(stderr, "serve: --data is required")
		return 2
	}
	c, err := client.Parse(*cluster)
	if err != nil {
		fmt.Fprintln(stderr, "serve:", err)
		return 2
	}
	peers := c.Addrs()
	if _, ok := peers[raft.ID(*id)]; !ok {
		fmt.Fprintf(stderr, "serve: cluster has no address for id %d\n", *id)
		return 2
	}
	if *election <= *heartbeat {
		fmt.Fprintln(stderr, "serve: --election-tick must be greater than --heartbeat-tick")
		return 2
	}

	srv, err := server.New(server.Config{
		ID:            raft.ID(*id),
		Peers:         peers,
		DataDir:       *data,
		Tick:          *tick,
		ElectionTick:  *election,
		HeartbeatTick: *heartbeat,
		SnapshotEvery: *snap,
		Log:           stderr,
	})
	if err != nil {
		fmt.Fprintln(stderr, "serve:", err)
		return 1
	}
	fmt.Fprintf(stdout, "faultline node %d listening on %s\n", *id, srv.Addr())
	ctx, cancel := newServeContext()
	defer cancel()
	if err := srv.Serve(ctx); err != nil {
		fmt.Fprintln(stderr, "serve:", err)
		return 1
	}
	fmt.Fprintf(stdout, "faultline node %s stopped\n", strconv.FormatUint(*id, 10))
	return 0
}
