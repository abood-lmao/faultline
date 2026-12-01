// Package check decides whether a key-value history is linearizable.
//
// The search is the Wing & Gong algorithm with Lowe's memoization, the same
// approach Porcupine uses: walk the history in time order, try to linearize
// any call whose response has not yet been passed, and backtrack when a
// response is reached before its call was placed. A cache of
// (linearized set, model state) pairs prunes states already explored.
//
// Keys are independent objects, so the history is split per key and each
// part is checked alone (P-compositionality, Horn & Kroening 2015). That
// turns one exponential search into many small ones.
package check

import (
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strings"
)

// Kind is the operation type.
type Kind uint8

const (
	Get Kind = iota + 1
	Put
	Delete
	CAS
)

func (k Kind) String() string {
	switch k {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	case CAS:
		return "cas"
	default:
		return "?"
	}
}

// Op is one completed or abandoned client operation.
//
// Call and Return are timestamps from a single clock. When Unknown is set
// the client never learned the outcome: the operation may have taken effect
// at any point after Call, or not at all, and its output is ignored.
type Op struct {
	Client  int    `json:"client"`
	Kind    Kind   `json:"kind"`
	Key     string `json:"key"`
	Value   string `json:"value,omitempty"`
	Old     string `json:"old,omitempty"`
	Call    int64  `json:"call"`
	Return  int64  `json:"return"`
	Unknown bool   `json:"unknown,omitempty"`

	OutValue string `json:"out_value,omitempty"`
	OutFound bool   `json:"out_found,omitempty"`
	OutOK    bool   `json:"out_ok,omitempty"`
}

func (o Op) String() string {
	var in string
	switch o.Kind {
	case Get, Delete:
		in = fmt.Sprintf("%s(%s)", o.Kind, o.Key)
	case Put:
		in = fmt.Sprintf("put(%s,%q)", o.Key, o.Value)
	case CAS:
		in = fmt.Sprintf("cas(%s,%q->%q)", o.Key, o.Old, o.Value)
	}
	if o.Unknown {
		return fmt.Sprintf("c%d %s -> ? [%d,inf)", o.Client, in, o.Call)
	}
	var out string
	switch o.Kind {
	case Get:
		if o.OutFound {
			out = fmt.Sprintf("%q", o.OutValue)
		} else {
			out = "missing"
		}
	case Put:
		out = "ok"
	case Delete:
		out = fmt.Sprintf("found=%v", o.OutFound)
	case CAS:
		out = fmt.Sprintf("ok=%v", o.OutOK)
	}
	return fmt.Sprintf("c%d %s -> %s [%d,%d]", o.Client, in, out, o.Call, o.Return)
}

type state struct {
	val    string
	exists bool
}

// step applies op to s and reports whether the recorded output is possible.
func step(s state, o *Op) (state, bool) {
	switch o.Kind {
	case Get:
		if o.Unknown {
			return s, true
		}
		return s, o.OutFound == s.exists && (!s.exists || o.OutValue == s.val)
	case Put:
		return state{val: o.Value, exists: true}, true
	case Delete:
		return state{}, o.Unknown || o.OutFound == s.exists
	case CAS:
		if s.exists && s.val == o.Old {
			return state{val: o.Value, exists: true}, o.Unknown || o.OutOK
		}
		return s, o.Unknown || !o.OutOK
	}
	return s, false
}

// Result is the verdict for a whole history.
type Result struct {
	OK bool
	// Undecided is set when a partition ran out of its step budget.
	Undecided bool
	// Key and Ops describe the first partition that failed.
	Key string
	Ops []Op
	// Prefix is the longest sequence of that partition's operations the
	// search managed to linearize before getting stuck.
	Prefix []Op
}

// Explain renders a failing result for humans.
func (r Result) Explain() string {
	if r.OK {
		return "linearizable"
	}
	var b strings.Builder
	if r.Undecided {
		fmt.Fprintf(&b, "key %q: search budget exhausted\n", r.Key)
	} else {
		fmt.Fprintf(&b, "key %q is not linearizable\n", r.Key)
	}
	b.WriteString("history:\n")
	for _, o := range r.Ops {
		fmt.Fprintf(&b, "  %s\n", o)
	}
	b.WriteString("longest linearizable prefix:\n")
	for _, o := range r.Prefix {
		fmt.Fprintf(&b, "  %s\n", o)
	}
	return b.String()
}

// DefaultBudget caps the search per key. Histories from the simulator
// finish far below it.
const DefaultBudget = 5_000_000

// Check verifies a history with the default budget.
func Check(ops []Op) Result { return CheckBudget(ops, DefaultBudget) }

// CheckBudget verifies a history, spending at most budget search steps on
// each key.
func CheckBudget(ops []Op, budget int) Result {
	parts := map[string][]Op{}
	for _, o := range ops {
		if o.Kind == Get && o.Unknown {
			continue
		}
		parts[o.Key] = append(parts[o.Key], o)
	}
	keys := make([]string, 0, len(parts))
	for k := range parts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	undecided := Result{OK: true}
	for _, k := range keys {
		ok, done, prefix := checkPart(parts[k], budget)
		if !done {
			if undecided.OK {
				undecided = Result{Undecided: true, Key: k, Ops: parts[k], Prefix: prefix}
			}
			continue
		}
		if !ok {
			return Result{Key: k, Ops: parts[k], Prefix: prefix}
		}
	}
	return undecided
}

type entry struct {
	call  bool
	op    int
	time  int64
	match *entry
	prev  *entry
	next  *entry
}

type frame struct {
	e *entry
	s state
}

type cached struct {
	bits []uint64
	s    state
}

func checkPart(ops []Op, budget int) (ok, done bool, prefix []Op) {
	if len(ops) == 0 {
		return true, true, nil
	}
	evs := make([]*entry, 0, 2*len(ops))
	for i := range ops {
		ret := ops[i].Return
		if ops[i].Unknown {
			ret = math.MaxInt64
		}
		c := &entry{call: true, op: i, time: ops[i].Call}
		r := &entry{op: i, time: ret}
		c.match = r
		evs = append(evs, c, r)
	}
	// At equal timestamps calls sort first, so ties count as overlapping
	// and never invent an ordering the clients did not observe.
	sort.SliceStable(evs, func(i, j int) bool {
		if evs[i].time != evs[j].time {
			return evs[i].time < evs[j].time
		}
		return evs[i].call && !evs[j].call
	})
	head := &entry{}
	prev := head
	for _, e := range evs {
		prev.next = e
		e.prev = prev
		prev = e
	}

	words := (len(ops) + 63) / 64
	bits := make([]uint64, words)
	cache := map[uint64][]cached{}
	seen := func(b []uint64, s state) bool {
		h := hashBits(b, s)
		for _, c := range cache[h] {
			if c.s == s && equalBits(c.bits, b) {
				return true
			}
		}
		cache[h] = append(cache[h], cached{bits: append([]uint64(nil), b...), s: s})
		return false
	}

	var stack []frame
	var best []int
	cur := state{}
	e := head.next
	for steps := 0; head.next != nil; steps++ {
		if steps >= budget {
			return false, false, opsAt(ops, best)
		}
		if e.call {
			next, legal := step(cur, &ops[e.op])
			if legal {
				bits[e.op/64] |= 1 << (e.op % 64)
				if !seen(bits, next) {
					stack = append(stack, frame{e: e, s: cur})
					if len(stack) > len(best) {
						best = best[:0]
						for _, f := range stack {
							best = append(best, f.e.op)
						}
					}
					cur = next
					lift(e)
					e = head.next
					continue
				}
				bits[e.op/64] &^= 1 << (e.op % 64)
			}
			e = e.next
			continue
		}
		if len(stack) == 0 {
			return false, true, opsAt(ops, best)
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		cur = top.s
		bits[top.e.op/64] &^= 1 << (top.e.op % 64)
		unlift(top.e)
		e = top.e.next
	}
	return true, true, nil
}

// lift removes a call and its return from the list.
func lift(c *entry) {
	c.prev.next = c.next
	c.next.prev = c.prev
	r := c.match
	r.prev.next = r.next
	if r.next != nil {
		r.next.prev = r.prev
	}
}

// unlift restores them, in reverse order of lift.
func unlift(c *entry) {
	r := c.match
	r.prev.next = r
	if r.next != nil {
		r.next.prev = r
	}
	c.prev.next = c
	c.next.prev = c
}

func hashBits(b []uint64, s state) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	for _, w := range b {
		for i := range buf {
			buf[i] = byte(w >> (8 * i))
		}
		h.Write(buf[:])
	}
	if s.exists {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	h.Write([]byte(s.val))
	return h.Sum64()
}

func equalBits(a, b []uint64) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func opsAt(ops []Op, idx []int) []Op {
	out := make([]Op, 0, len(idx))
	for _, i := range idx {
		out = append(out, ops[i])
	}
	return out
}
