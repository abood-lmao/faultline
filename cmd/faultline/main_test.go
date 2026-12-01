package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/abood-lmao/faultline/internal/client"
	"github.com/abood-lmao/faultline/internal/sim"
)

func TestVersionAndHelp(t *testing.T) {
	var out, err bytes.Buffer
	if code := run([]string{"version"}, &out, &err); code != 0 || !strings.Contains(out.String(), "faultline 0.1.0") {
		t.Fatalf("version code=%d out=%q err=%q", code, out.String(), err.String())
	}
	out.Reset()
	err.Reset()
	if code := run([]string{"help"}, &out, &err); code != 0 || !strings.Contains(out.String(), "faultline serve") {
		t.Fatalf("help code=%d out=%q", code, out.String())
	}
	out.Reset()
	err.Reset()
	if code := run([]string{"nope"}, &out, &err); code != 2 {
		t.Fatalf("unknown code=%d", code)
	}
	out.Reset()
	err.Reset()
	if code := run([]string{"sim", "-h"}, &out, &err); code != 0 {
		t.Fatalf("sim help code=%d err=%q", code, err.String())
	}
	out.Reset()
	err.Reset()
	if code := run([]string{"sim", "--bug", "not-a-bug"}, &out, &err); code != 2 {
		t.Fatalf("bad bug code=%d err=%q", code, err.String())
	}
}

func TestSimJSON(t *testing.T) {
	var out, err bytes.Buffer
	code := run([]string{"sim", "--seed", "1", "--nodes", "3", "--duration", "400ms", "--quiesce", "400ms", "--json"}, &out, &err)
	if code != 0 && code != 1 {
		t.Fatalf("code=%d err=%s", code, err.String())
	}
	var sum sim.Summary
	if err := json.Unmarshal(out.Bytes(), &sum); err != nil {
		t.Fatalf("json: %v\n%s", err, out.String())
	}
	if sum.Seed != 1 {
		t.Fatalf("seed %d", sum.Seed)
	}
}

func TestVizWritesFile(t *testing.T) {
	dir := t.TempDir()
	trace := filepath.Join(dir, "trace.json")
	body := []byte(`{"seed":3,"nodes":[1],"events":[{"t":1,"k":"state","n":1,"role":"leader","term":1,"commit":1}],"result":{"ok":true,"seed":3}}`)
	if err := os.WriteFile(trace, body, 0o644); err != nil {
		t.Fatal(err)
	}
	outPath := filepath.Join(dir, "view.html")
	var out, errb bytes.Buffer
	if code := run([]string{"viz", trace, "--out", outPath}, &out, &errb); code != 0 {
		t.Fatalf("code=%d err=%s", code, errb.String())
	}
	got, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(got, []byte("faultline")) || !bytes.Contains(got, []byte(`"seed":3`)) && !bytes.Contains(got, []byte(`"seed": 3`)) {
		t.Fatal("viewer file missing trace")
	}
}

func TestSingleNodeCommands(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prev := newServeContext
	newServeContext = func() (context.Context, context.CancelFunc) {
		return ctx, func() {}
	}
	defer func() { newServeContext = prev }()

	dir := t.TempDir()
	spec := "1=" + addr
	var out, errb bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"serve", "--id", "1", "--cluster", spec, "--data", dir,
			"--tick", "15ms", "--election-tick", "5", "--heartbeat-tick", "1",
			"--snapshot-every", "8",
		}, &out, &errb)
	}()

	c, err := client.Parse(spec)
	if err != nil {
		t.Fatal(err)
	}
	c.Timeout = time.Second
	deadline := time.Now().Add(8 * time.Second)
	var putErr error
	for time.Now().Before(deadline) {
		pctx, stop := context.WithTimeout(context.Background(), 400*time.Millisecond)
		putErr = c.Put(pctx, "k", "v")
		stop()
		if putErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if putErr != nil {
		t.Fatalf("put: %v\n%s", putErr, errb.String())
	}
	got, found, err := c.Get(context.Background(), "k")
	if err != nil || !found || got != "v" {
		t.Fatalf("get %q found=%v err=%v", got, found, err)
	}
	ok, err := c.CAS(context.Background(), "k", "v", "v2")
	if err != nil || !ok {
		t.Fatalf("cas ok=%v err=%v", ok, err)
	}
	if found, err = c.Delete(context.Background(), "k"); err != nil || !found {
		t.Fatalf("delete found=%v err=%v", found, err)
	}
	_, found, err = c.Get(context.Background(), "k")
	if err != nil || found {
		t.Fatalf("after delete found=%v err=%v", found, err)
	}

	var sout, serr bytes.Buffer
	if code := run([]string{"status", "--cluster", spec}, &sout, &serr); code != 0 {
		t.Fatalf("status code=%d err=%s", code, serr.String())
	}
	if !strings.Contains(sout.String(), "leader") {
		t.Fatalf("status:\n%s", sout.String())
	}
	var gout, gerr bytes.Buffer
	if code := run([]string{"get", "--cluster", spec, "missing-key"}, &gout, &gerr); code != 1 {
		t.Fatalf("missing get code=%d out=%q err=%q", code, gout.String(), gerr.String())
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit %d\n%s", code, errb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not stop")
	}
}
