package sim

import (
	"encoding/binary"
	"hash"
	"hash/fnv"
)

// Event kinds in a trace.
const (
	EvState     = "state"
	EvMsg       = "msg"
	EvCrash     = "crash"
	EvRestart   = "restart"
	EvPause     = "pause"
	EvStorm     = "storm"
	EvPartition = "partition"
	EvHeal      = "heal"
	EvCall      = "call"
	EvReturn    = "return"
	EvViolation = "violation"
	EvQuiesce   = "quiesce"
)

// Event is one line of a trace. Times are virtual milliseconds.
type Event struct {
	T    int64  `json:"t"`
	Kind string `json:"k"`
	Node uint64 `json:"n,omitempty"`

	// state
	Role   string `json:"role,omitempty"`
	Term   uint64 `json:"term,omitempty"`
	Commit uint64 `json:"commit,omitempty"`
	Lead   uint64 `json:"lead,omitempty"`
	Last   uint64 `json:"last,omitempty"`

	// msg
	From    uint64 `json:"from,omitempty"`
	To      uint64 `json:"to,omitempty"`
	Type    string `json:"type,omitempty"`
	At      int64  `json:"at,omitempty"`
	Drop    bool   `json:"drop,omitempty"`
	Entries int    `json:"entries,omitempty"`

	// partition: blocked directed links
	Blocked [][2]uint64 `json:"blocked,omitempty"`

	// restart
	Torn int64 `json:"torn,omitempty"`

	// call / return
	Client int    `json:"c,omitempty"`
	Op     string `json:"op,omitempty"`
	Key    string `json:"key,omitempty"`
	Value  string `json:"value,omitempty"`
	Result string `json:"result,omitempty"`

	// violation
	Check  string `json:"check,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Trace is a full recording of one run, the input to the viewer.
type Trace struct {
	Seed     uint64   `json:"seed"`
	Nodes    []uint64 `json:"nodes"`
	Clients  int      `json:"clients"`
	Duration int64    `json:"duration"`
	End      int64    `json:"end"`
	Params   Params   `json:"params"`
	Bug      string   `json:"bug,omitempty"`
	Events   []Event  `json:"events"`
	Result   *Summary `json:"result"`
}

// recorder hashes every event so two runs can be compared bit for bit, and
// keeps the events only when a trace was requested.
type recorder struct {
	keep   bool
	events []Event
	h      hash.Hash64
	buf    []byte
}

func newRecorder(keep bool) *recorder {
	return &recorder{keep: keep, h: fnv.New64a()}
}

func (r *recorder) add(e Event) {
	b := r.buf[:0]
	b = binary.LittleEndian.AppendUint64(b, uint64(e.T))
	b = append(b, e.Kind...)
	b = binary.LittleEndian.AppendUint64(b, e.Node)
	b = append(b, e.Role...)
	b = binary.LittleEndian.AppendUint64(b, e.Term)
	b = binary.LittleEndian.AppendUint64(b, e.Commit)
	b = binary.LittleEndian.AppendUint64(b, e.Lead)
	b = binary.LittleEndian.AppendUint64(b, e.From)
	b = binary.LittleEndian.AppendUint64(b, e.To)
	b = append(b, e.Type...)
	b = binary.LittleEndian.AppendUint64(b, uint64(e.At))
	if e.Drop {
		b = append(b, 1)
	}
	b = binary.LittleEndian.AppendUint64(b, uint64(e.Client))
	b = append(b, e.Op...)
	b = append(b, e.Key...)
	b = append(b, e.Value...)
	b = append(b, e.Result...)
	b = append(b, e.Detail...)
	r.buf = b
	r.h.Write(b)
	if r.keep {
		r.events = append(r.events, e)
	}
}
