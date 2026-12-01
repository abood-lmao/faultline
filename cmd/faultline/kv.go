package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"slices"
	"text/tabwriter"
	"time"

	"github.com/abood-lmao/faultline/internal/client"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/wire"
)

func runKV(cmd string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cluster := fs.String("cluster", "", "replicas as ID=HOST:PORT")
	timeout := fs.Duration("timeout", 8*time.Second, "how long to retry before giving up")
	usage := func() {
		fmt.Fprintf(stderr, "usage: faultline %s --cluster ID=HOST:PORT,... %s\n", cmd, kvUsageArgs(cmd))
	}
	fs.Usage = func() {
		usage()
		fs.PrintDefaults()
	}
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	c, err := client.Parse(*cluster)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", cmd, err)
		return 2
	}
	c.Timeout = *timeout
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch cmd {
	case "get":
		if fs.NArg() != 1 {
			usage()
			return 2
		}
		val, found, err := c.Get(ctx, fs.Arg(0))
		if err != nil {
			fmt.Fprintf(stderr, "get: %v\n", err)
			return 1
		}
		if !found {
			fmt.Fprintln(stderr, "missing")
			return 1
		}
		fmt.Fprintln(stdout, val)
		return 0
	case "put":
		if fs.NArg() != 2 {
			usage()
			return 2
		}
		if err := c.Put(ctx, fs.Arg(0), fs.Arg(1)); err != nil {
			fmt.Fprintf(stderr, "put: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, "ok")
		return 0
	case "delete":
		if fs.NArg() != 1 {
			usage()
			return 2
		}
		found, err := c.Delete(ctx, fs.Arg(0))
		if err != nil {
			fmt.Fprintf(stderr, "delete: %v\n", err)
			return 1
		}
		if found {
			fmt.Fprintln(stdout, "deleted")
		} else {
			fmt.Fprintln(stdout, "absent")
		}
		return 0
	case "cas":
		if fs.NArg() != 3 {
			usage()
			return 2
		}
		ok, err := c.CAS(ctx, fs.Arg(0), fs.Arg(1), fs.Arg(2))
		if err != nil {
			fmt.Fprintf(stderr, "cas: %v\n", err)
			return 1
		}
		if !ok {
			fmt.Fprintln(stdout, "unchanged")
			return 1
		}
		fmt.Fprintln(stdout, "swapped")
		return 0
	case "status":
		if fs.NArg() != 0 {
			fmt.Fprintf(stderr, "status: unexpected argument %q\n", fs.Arg(0))
			return 2
		}
		sts, err := c.Status(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "status: %v\n", err)
			return 1
		}
		writeStatus(stdout, c, sts)
		return 0
	default:
		fmt.Fprintf(stderr, "faultline: unknown command %q\n", cmd)
		return 2
	}
}

func kvUsageArgs(cmd string) string {
	switch cmd {
	case "get", "delete":
		return "KEY"
	case "put":
		return "KEY VALUE"
	case "cas":
		return "KEY OLD NEW"
	default:
		return ""
	}
}

func writeStatus(w io.Writer, c *client.Client, sts []wire.Reply) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "id\trole\tterm\tcommit\tapplied\taddress")
	byID := map[raft.ID]wire.Reply{}
	for _, st := range sts {
		byID[st.ID] = st
	}
	addrs := c.Addrs()
	ids := make([]raft.ID, 0, len(addrs))
	for id := range addrs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		st, ok := byID[id]
		if !ok {
			fmt.Fprintf(tw, "%d\t-\t-\t-\t-\t%s\n", id, addrs[id])
			continue
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%d\t%s\n", st.ID, st.Role, st.Term, st.Commit, st.Applied, addrs[id])
	}
	_ = tw.Flush()
}
