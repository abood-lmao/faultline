// Package wire is the framing used between replicas and by clients.
//
// A frame is little-endian:
//
//	magic "FL01" | body length u32 | crc32c u32 | body
//
// The checksum covers the body. The first body byte is the kind, and the
// rest is the payload. A frame that is cut short or fails its checksum is
// rejected; callers close the connection.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/abood-lmao/faultline/internal/raft"
)

const (
	magic0 = 'F'
	magic1 = 'L'
	magic2 = '0'
	magic3 = '1'

	headerLen = 12

	// MaxBody bounds one frame so a corrupt length cannot force a huge allocation.
	MaxBody = 16 << 20

	// MaxEntries bounds the entry array inside one Raft message.
	MaxEntries = 4096
)

const (
	KindRaft  byte = 1
	KindCall  byte = 2
	KindReply byte = 3
)

// Client operations. Status is local to the replica that answers it.
const (
	OpGet    byte = 1
	OpPut    byte = 2
	OpDelete byte = 3
	OpCAS    byte = 4
	OpStatus byte = 5
)

// Reply codes.
const (
	CodeOK        byte = 0
	CodeNotLeader byte = 1
	CodeError     byte = 2
	CodeStatus    byte = 3
)

var (
	// ErrFrame means the bytes are not a valid frame or payload.
	ErrFrame = errors.New("wire: bad frame")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// WriteFrame writes one frame. payload does not include the kind byte.
func WriteFrame(w io.Writer, kind byte, payload []byte) error {
	if len(payload) > MaxBody-1 {
		return fmt.Errorf("wire: payload is %d bytes", len(payload))
	}
	body := make([]byte, 1+len(payload))
	body[0] = kind
	copy(body[1:], payload)
	var hdr [headerLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = magic0, magic1, magic2, magic3
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[8:], crc32.Checksum(body, castagnoli))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return nil
}

// ReadFrame reads one frame. payload excludes the kind byte.
func ReadFrame(r io.Reader) (kind byte, payload []byte, err error) {
	var hdr [headerLen]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	if hdr[0] != magic0 || hdr[1] != magic1 || hdr[2] != magic2 || hdr[3] != magic3 {
		return 0, nil, ErrFrame
	}
	n := binary.LittleEndian.Uint32(hdr[4:])
	if n == 0 || n > MaxBody {
		return 0, nil, ErrFrame
	}
	body := make([]byte, n)
	if _, err = io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(hdr[8:]) {
		return 0, nil, ErrFrame
	}
	return body[0], body[1:], nil
}

// Call is a client request.
type Call struct {
	Op     byte
	Key    string
	Value  string
	Old    string
	Client uint64
	Seq    uint64
}

// Reply is a client response. Status fields are set when Code is CodeStatus.
type Reply struct {
	Code      byte
	Lead      raft.ID
	Found     bool
	OK        bool
	Value     string
	Err       string
	ID        raft.ID
	Role      string
	Term      uint64
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	SnapIndex uint64
}

// EncodeMessage serializes a Raft message.
func EncodeMessage(m raft.Message) ([]byte, error) {
	code, ok := msgCode(m.Type)
	if !ok {
		return nil, fmt.Errorf("wire: unknown message type %q", m.Type)
	}
	e := enc{}
	e.u8(code)
	e.u64(uint64(m.From))
	e.u64(uint64(m.To))
	e.u64(m.Term)
	e.u64(m.LogTerm)
	e.u64(m.Index)
	e.u64(m.Commit)
	e.u64(m.HintTerm)
	e.u64(m.HintIndex)
	e.u64(m.Context)
	if m.Reject {
		e.u8(1)
	} else {
		e.u8(0)
	}
	if len(m.Entries) > MaxEntries {
		return nil, fmt.Errorf("wire: %d entries", len(m.Entries))
	}
	e.u32(uint32(len(m.Entries)))
	for _, ent := range m.Entries {
		e.u64(ent.Term)
		e.u64(ent.Index)
		e.u8(byte(ent.Type))
		e.bytes(ent.Data)
	}
	if m.Snapshot != nil {
		e.u8(1)
		e.u64(m.Snapshot.Index)
		e.u64(m.Snapshot.Term)
		e.bytes(m.Snapshot.Data)
	} else {
		e.u8(0)
	}
	return e.b, nil
}

// DecodeMessage parses a payload from EncodeMessage.
func DecodeMessage(b []byte) (raft.Message, error) {
	d := dec{b: b}
	var m raft.Message
	typ, ok := msgType(d.u8())
	if d.err == nil && !ok {
		return raft.Message{}, fmt.Errorf("%w: message type", ErrFrame)
	}
	m.Type = typ
	m.From = raft.ID(d.u64())
	m.To = raft.ID(d.u64())
	m.Term = d.u64()
	m.LogTerm = d.u64()
	m.Index = d.u64()
	m.Commit = d.u64()
	m.HintTerm = d.u64()
	m.HintIndex = d.u64()
	m.Context = d.u64()
	m.Reject = d.u8() != 0
	n := d.u32()
	if d.err == nil && n > MaxEntries {
		return raft.Message{}, fmt.Errorf("%w: entry count", ErrFrame)
	}
	if n > 0 {
		m.Entries = make([]raft.Entry, 0, n)
	}
	for i := uint32(0); i < n && d.err == nil; i++ {
		ent := raft.Entry{Term: d.u64(), Index: d.u64(), Type: raft.EntryType(d.u8())}
		ent.Data = d.bytes()
		m.Entries = append(m.Entries, ent)
	}
	if d.u8() == 1 {
		s := raft.Snapshot{Index: d.u64(), Term: d.u64()}
		s.Data = d.bytes()
		if d.err == nil {
			m.Snapshot = &s
		}
	}
	if d.err != nil {
		return raft.Message{}, d.err
	}
	if len(d.b) != 0 {
		return raft.Message{}, fmt.Errorf("%w: trailing bytes", ErrFrame)
	}
	return m, nil
}

// EncodeCall serializes a client request.
func EncodeCall(c Call) []byte {
	e := enc{}
	e.u8(c.Op)
	e.u64(c.Client)
	e.u64(c.Seq)
	e.str(c.Key)
	e.str(c.Value)
	e.str(c.Old)
	return e.b
}

// DecodeCall parses a payload from EncodeCall.
func DecodeCall(b []byte) (Call, error) {
	d := dec{b: b}
	c := Call{Op: d.u8(), Client: d.u64(), Seq: d.u64()}
	c.Key = d.str()
	c.Value = d.str()
	c.Old = d.str()
	if d.err != nil {
		return Call{}, d.err
	}
	if len(d.b) != 0 {
		return Call{}, fmt.Errorf("%w: trailing bytes", ErrFrame)
	}
	return c, nil
}

// EncodeReply serializes a client response.
func EncodeReply(r Reply) []byte {
	e := enc{}
	e.u8(r.Code)
	e.u64(uint64(r.Lead))
	e.u8(b8(r.Found))
	e.u8(b8(r.OK))
	e.str(r.Value)
	e.str(r.Err)
	e.u64(uint64(r.ID))
	e.str(r.Role)
	e.u64(r.Term)
	e.u64(r.Commit)
	e.u64(r.Applied)
	e.u64(r.LastIndex)
	e.u64(r.SnapIndex)
	return e.b
}

// DecodeReply parses a payload from EncodeReply.
func DecodeReply(b []byte) (Reply, error) {
	d := dec{b: b}
	r := Reply{
		Code:      d.u8(),
		Lead:      raft.ID(d.u64()),
		Found:     d.u8() != 0,
		OK:        d.u8() != 0,
		Value:     d.str(),
		Err:       d.str(),
		ID:        raft.ID(d.u64()),
		Role:      d.str(),
		Term:      d.u64(),
		Commit:    d.u64(),
		Applied:   d.u64(),
		LastIndex: d.u64(),
		SnapIndex: d.u64(),
	}
	if d.err != nil {
		return Reply{}, d.err
	}
	if len(d.b) != 0 {
		return Reply{}, fmt.Errorf("%w: trailing bytes", ErrFrame)
	}
	return r, nil
}

func b8(v bool) byte {
	if v {
		return 1
	}
	return 0
}

func msgCode(t raft.MsgType) (byte, bool) {
	switch t {
	case raft.MsgApp:
		return 1, true
	case raft.MsgAppResp:
		return 2, true
	case raft.MsgVote:
		return 3, true
	case raft.MsgVoteResp:
		return 4, true
	case raft.MsgPreVote:
		return 5, true
	case raft.MsgPreVoteResp:
		return 6, true
	case raft.MsgSnap:
		return 7, true
	case raft.MsgSnapResp:
		return 8, true
	case raft.MsgProp:
		return 9, true
	case raft.MsgRead:
		return 10, true
	default:
		return 0, false
	}
}

func msgType(c byte) (raft.MsgType, bool) {
	switch c {
	case 1:
		return raft.MsgApp, true
	case 2:
		return raft.MsgAppResp, true
	case 3:
		return raft.MsgVote, true
	case 4:
		return raft.MsgVoteResp, true
	case 5:
		return raft.MsgPreVote, true
	case 6:
		return raft.MsgPreVoteResp, true
	case 7:
		return raft.MsgSnap, true
	case 8:
		return raft.MsgSnapResp, true
	case 9:
		return raft.MsgProp, true
	case 10:
		return raft.MsgRead, true
	default:
		return "", false
	}
}

type enc struct{ b []byte }

func (e *enc) u8(v byte)    { e.b = append(e.b, v) }
func (e *enc) u32(v uint32) { e.b = binary.LittleEndian.AppendUint32(e.b, v) }
func (e *enc) u64(v uint64) { e.b = binary.LittleEndian.AppendUint64(e.b, v) }
func (e *enc) bytes(p []byte) {
	e.u32(uint32(len(p)))
	e.b = append(e.b, p...)
}
func (e *enc) str(s string) { e.bytes([]byte(s)) }

type dec struct {
	b   []byte
	err error
}

func (d *dec) need(n int) bool {
	if d.err != nil {
		return false
	}
	if len(d.b) < n {
		d.err = fmt.Errorf("%w: truncated", ErrFrame)
		return false
	}
	return true
}

func (d *dec) u8() byte {
	if !d.need(1) {
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *dec) u32() uint32 {
	if !d.need(4) {
		return 0
	}
	v := binary.LittleEndian.Uint32(d.b)
	d.b = d.b[4:]
	return v
}

func (d *dec) u64() uint64 {
	if !d.need(8) {
		return 0
	}
	v := binary.LittleEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

func (d *dec) bytes() []byte {
	n := d.u32()
	if d.err != nil {
		return nil
	}
	if n > MaxBody {
		d.err = fmt.Errorf("%w: blob length", ErrFrame)
		return nil
	}
	if !d.need(int(n)) {
		return nil
	}
	if n == 0 {
		return nil
	}
	v := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return v
}

func (d *dec) str() string { return string(d.bytes()) }
