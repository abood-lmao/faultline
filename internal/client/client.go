// Package client talks to a faultline cluster.
//
// A Client is safe for one goroutine. Writes carry a client id and a
// sequence number. Retries of one call reuse that sequence number, so the
// state machine applies the write once. A new call uses the next number.
// If a call returns an error, the write may or may not have been applied;
// the caller decides whether to issue a new one.
package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/abood-lmao/faultline/internal/node"
	"github.com/abood-lmao/faultline/internal/raft"
	"github.com/abood-lmao/faultline/internal/wire"
)

// ErrTimeout means every replica failed to answer before the deadline.
var ErrTimeout = errors.New("client: timed out")

// Client is a cluster handle.
type Client struct {
	ids     []raft.ID
	addrs   map[raft.ID]string
	prefer  raft.ID
	id      uint64
	seq     uint64
	Timeout time.Duration
}

// Parse builds a client from "1=host:port,2=host:port".
func Parse(spec string) (*Client, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("client: empty cluster")
	}
	addrs := map[raft.ID]string{}
	var ids []raft.ID
	for _, part := range strings.Split(spec, ",") {
		idText, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || addr == "" {
			return nil, fmt.Errorf("client: want ID=HOST:PORT in %q", part)
		}
		n, err := strconv.ParseUint(idText, 10, 64)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("client: bad id %q", idText)
		}
		id := raft.ID(n)
		if _, exists := addrs[id]; exists {
			return nil, fmt.Errorf("client: duplicate id %d", id)
		}
		addrs[id] = addr
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return nil, fmt.Errorf("client: %w", err)
	}
	cid := binary.LittleEndian.Uint64(buf[:])
	if cid == 0 {
		cid = 1
	}
	return &Client{
		ids:     ids,
		addrs:   addrs,
		id:      cid,
		Timeout: 8 * time.Second,
	}, nil
}

// Addrs returns the cluster addresses, ordered by id.
func (c *Client) Addrs() map[raft.ID]string {
	out := make(map[raft.ID]string, len(c.addrs))
	for id, addr := range c.addrs {
		out[id] = addr
	}
	return out
}

// Spec is the cluster string, stable across calls.
func (c *Client) Spec() string {
	parts := make([]string, len(c.ids))
	for i, id := range c.ids {
		parts[i] = fmt.Sprintf("%d=%s", id, c.addrs[id])
	}
	return strings.Join(parts, ",")
}

// Put writes key. value may be empty.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.write(ctx, wire.OpPut, key, value, "")
	return err
}

// Delete removes key. Deleting a missing key succeeds.
func (c *Client) Delete(ctx context.Context, key string) (found bool, err error) {
	rep, err := c.write(ctx, wire.OpDelete, key, "", "")
	if err != nil {
		return false, err
	}
	return rep.Found, nil
}

// CAS swaps key from old to value when the current value equals old.
// ok is false when the key is missing or holds a different value; err is
// nil in that case because the replica answered.
func (c *Client) CAS(ctx context.Context, key, old, value string) (ok bool, err error) {
	rep, err := c.write(ctx, wire.OpCAS, key, value, old)
	if err != nil {
		return false, err
	}
	return rep.OK, nil
}

// Get reads key from a quorum-confirmed leader.
func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	rep, err := c.call(ctx, wire.Call{Op: wire.OpGet, Key: key})
	if err != nil {
		return "", false, err
	}
	if rep.Code == wire.CodeError {
		return "", false, errors.New(rep.Err)
	}
	return rep.Value, rep.Found, nil
}

// Status asks every replica that answers. Missing replicas are skipped.
func (c *Client) Status(ctx context.Context) ([]wire.Reply, error) {
	var out []wire.Reply
	var last error
	for _, id := range c.ids {
		tctx, cancel := context.WithTimeout(ctx, time.Second)
		rep, err := c.roundTrip(tctx, c.addrs[id], wire.Call{Op: wire.OpStatus})
		cancel()
		if err != nil {
			last = err
			continue
		}
		if rep.Code != wire.CodeStatus && rep.Code != wire.CodeOK {
			last = fmt.Errorf("client: node %d: %s", id, rep.Err)
			continue
		}
		out = append(out, rep)
	}
	if len(out) == 0 {
		if last == nil {
			last = ErrTimeout
		}
		return nil, last
	}
	return out, nil
}

func (c *Client) write(ctx context.Context, op byte, key, value, old string) (wire.Reply, error) {
	c.seq++
	rep, err := c.call(ctx, wire.Call{
		Op: op, Key: key, Value: value, Old: old,
		Client: c.id, Seq: c.seq,
	})
	if err != nil {
		return wire.Reply{}, err
	}
	if rep.Code == wire.CodeError {
		return wire.Reply{}, errors.New(rep.Err)
	}
	return rep, nil
}

// call retries until the deadline. Retries reuse call, including its
// sequence number, so a write is applied once.
func (c *Client) call(ctx context.Context, call wire.Call) (wire.Reply, error) {
	deadline := time.Now().Add(c.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var last error
	for {
		if err := ctx.Err(); err != nil {
			return wire.Reply{}, err
		}
		if !time.Now().Before(deadline) {
			break
		}
		for _, id := range c.order() {
			remain := time.Until(deadline)
			if remain <= 0 {
				break
			}
			attempt := min(remain, 700*time.Millisecond)
			tctx, cancel := context.WithTimeout(ctx, attempt)
			rep, err := c.roundTrip(tctx, c.addrs[id], call)
			cancel()
			if err != nil {
				last = err
				continue
			}
			if rep.Lead != 0 {
				c.prefer = rep.Lead
			}
			if rep.Code == wire.CodeNotLeader {
				last = node.ErrNotLeader
				continue
			}
			return rep, nil
		}
		select {
		case <-ctx.Done():
			return wire.Reply{}, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	if last == nil {
		last = ErrTimeout
	}
	return wire.Reply{}, last
}

func (c *Client) order() []raft.ID {
	if c.prefer == 0 {
		return c.ids
	}
	out := make([]raft.ID, 0, len(c.ids))
	if _, ok := c.addrs[c.prefer]; ok {
		out = append(out, c.prefer)
	}
	for _, id := range c.ids {
		if id != c.prefer {
			out = append(out, id)
		}
	}
	return out
}

func (c *Client) roundTrip(ctx context.Context, addr string, call wire.Call) (wire.Reply, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return wire.Reply{}, err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if err := wire.WriteFrame(conn, wire.KindCall, wire.EncodeCall(call)); err != nil {
		return wire.Reply{}, err
	}
	kind, payload, err := wire.ReadFrame(conn)
	if err != nil {
		return wire.Reply{}, err
	}
	if kind != wire.KindReply {
		return wire.Reply{}, fmt.Errorf("wire: reply kind %d", kind)
	}
	return wire.DecodeReply(payload)
}
