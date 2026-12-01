package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/abood-lmao/faultline/internal/viz"
)

func runViz(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("viz", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "serve the viewer on this address (default 127.0.0.1:0 when --out is omitted)")
	out := fs.String("out", "", "also write a self-contained HTML file")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: faultline viz TRACE.json [--addr HOST:PORT] [--out FILE.html]")
		return 2
	}
	raw, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, "viz:", err)
		return 1
	}
	page, err := viz.Page(raw)
	if err != nil {
		fmt.Fprintln(stderr, "viz:", err)
		return 1
	}
	if *out != "" {
		if err := os.WriteFile(*out, page, 0o644); err != nil {
			fmt.Fprintln(stderr, "viz:", err)
			return 1
		}
		fmt.Fprintf(stdout, "wrote %s\n", *out)
	}
	serve := *addr != "" || *out == ""
	if !serve {
		return 0
	}
	if *addr == "" {
		*addr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintln(stderr, "viz:", err)
		return 1
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			_, _ = w.Write(page)
		}),
	}
	fmt.Fprintf(stdout, "viewer: http://%s/\n", ln.Addr())
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(stderr, "viz:", err)
		return 1
	}
	return 0
}
