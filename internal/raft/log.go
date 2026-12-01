package raft

import "fmt"

// log is the Raft log plus the last installed snapshot.
//
// Entries are contiguous. ents[0] has index snapIndex+1 when the log is
// non-empty. Index 0 means "no entry". A snapshot stands in for every
// entry at or below snapIndex; those entries are not stored individually.
type log struct {
	snapIndex uint64
	snapTerm  uint64
	snapData  []byte
	ents      []Entry
}

func (l *log) lastIndex() uint64 {
	if n := len(l.ents); n > 0 {
		return l.ents[n-1].Index
	}
	return l.snapIndex
}

func (l *log) lastTerm() uint64 {
	if n := len(l.ents); n > 0 {
		return l.ents[n-1].Term
	}
	return l.snapTerm
}

func (l *log) term(index uint64) (uint64, bool) {
	// Index 0 is the empty-log sentinel. A snapshot uses snapIndex, which is
	// also 0 when nothing has been compacted, and its term is 0.
	if index == l.snapIndex {
		return l.snapTerm, true
	}
	if index < l.snapIndex || index > l.lastIndex() {
		return 0, false
	}
	return l.ents[index-l.snapIndex-1].Term, true
}

func (l *log) entry(index uint64) (Entry, bool) {
	if index <= l.snapIndex || index > l.lastIndex() {
		return Entry{}, false
	}
	return l.ents[index-l.snapIndex-1], true
}

func (l *log) snapshot() Snapshot {
	return Snapshot{
		Index: l.snapIndex,
		Term:  l.snapTerm,
		Data:  append([]byte(nil), l.snapData...),
	}
}

// slice returns up to maxN entries starting at index from.
// The returned slice aliases the log; callers that retain it must copy.
func (l *log) slice(from uint64, maxN int) []Entry {
	if from <= l.snapIndex || from > l.lastIndex() || maxN <= 0 {
		return nil
	}
	start := int(from - l.snapIndex - 1)
	end := len(l.ents)
	if end-start > maxN {
		end = start + maxN
	}
	return l.ents[start:end]
}

func (l *log) append(e Entry) {
	l.ents = append(l.ents, e)
}

// appendFrom matches prevIndex/prevTerm and then appends ents, truncating a
// conflicting suffix. newEnts are the entries that were not already present.
// truncFrom is the first index removed, or 0 if the log was not truncated.
func (l *log) appendFrom(prevIndex, prevTerm uint64, ents []Entry) (newEnts []Entry, truncFrom uint64, ok bool) {
	if prevIndex < l.snapIndex {
		return nil, 0, false
	}
	have, exists := l.term(prevIndex)
	if !exists || have != prevTerm {
		return nil, 0, false
	}
	for i := range ents {
		want := prevIndex + uint64(i) + 1
		if ents[i].Index != want {
			return nil, 0, false
		}
	}
	for i := range ents {
		idx := ents[i].Index
		if t, exists := l.term(idx); exists {
			if t == ents[i].Term {
				continue
			}
			cut := int(idx - l.snapIndex - 1)
			l.ents = l.ents[:cut]
			rest := cloneEntries(ents[i:])
			l.ents = append(l.ents, rest...)
			return rest, idx, true
		}
		rest := cloneEntries(ents[i:])
		l.ents = append(l.ents, rest...)
		return rest, 0, true
	}
	return nil, 0, true
}

// conflictHint implements the fast-backup hint from the Raft dissertation:
// the term at the rejected index and the first index that carries that term.
// A zero term means the log is shorter than prevIndex; the index is then
// lastIndex+1.
func (l *log) conflictHint(prev uint64) (term, index uint64) {
	if prev > l.lastIndex() || prev < l.snapIndex {
		return 0, l.lastIndex() + 1
	}
	term, ok := l.term(prev)
	if !ok {
		return 0, l.lastIndex() + 1
	}
	index = prev
	for index > l.snapIndex+1 {
		t, ok := l.term(index - 1)
		if !ok || t != term {
			break
		}
		index--
	}
	if index == l.snapIndex+1 {
		if t, ok := l.term(l.snapIndex); ok && t == term && l.snapIndex > 0 {
			index = l.snapIndex
		}
	}
	return term, index
}

func (l *log) lastIndexOfTerm(term uint64) uint64 {
	for i := l.lastIndex(); i > l.snapIndex; i-- {
		t, _ := l.term(i)
		if t == term {
			return i
		}
		if t < term {
			return 0
		}
	}
	if l.snapIndex > 0 && l.snapTerm == term {
		return l.snapIndex
	}
	return 0
}

func (l *log) isUpToDate(index, term uint64) bool {
	lt := l.lastTerm()
	if term != lt {
		return term > lt
	}
	return index >= l.lastIndex()
}

func (l *log) compact(s Snapshot) error {
	if s.Index < l.snapIndex {
		return fmt.Errorf("raft: snapshot index %d older than %d", s.Index, l.snapIndex)
	}
	if s.Index == l.snapIndex {
		l.snapData = append([]byte(nil), s.Data...)
		return nil
	}
	if s.Index > l.lastIndex() {
		return fmt.Errorf("raft: snapshot index %d past last index %d", s.Index, l.lastIndex())
	}
	t, ok := l.term(s.Index)
	if !ok || t != s.Term {
		return fmt.Errorf("raft: snapshot term mismatch at index %d", s.Index)
	}
	var rest []Entry
	for _, e := range l.ents {
		if e.Index > s.Index {
			rest = append(rest, e)
		}
	}
	l.ents = rest
	l.snapIndex = s.Index
	l.snapTerm = s.Term
	l.snapData = append([]byte(nil), s.Data...)
	return nil
}

func (l *log) restore(s Snapshot) {
	l.snapIndex = s.Index
	l.snapTerm = s.Term
	l.snapData = append([]byte(nil), s.Data...)
	l.ents = nil
}

func (l *log) entries() []Entry {
	return cloneEntries(l.ents)
}

func validateLog(snapIndex uint64, ents []Entry) error {
	for i := range ents {
		want := snapIndex + uint64(i) + 1
		if ents[i].Index != want {
			return fmt.Errorf("raft: log index %d, want %d", ents[i].Index, want)
		}
		if i > 0 && ents[i].Term < ents[i-1].Term {
			return fmt.Errorf("raft: log term went backwards at index %d", ents[i].Index)
		}
	}
	return nil
}

func cloneEntries(in []Entry) []Entry {
	if len(in) == 0 {
		return nil
	}
	out := make([]Entry, len(in))
	for i := range in {
		out[i] = in[i]
		if in[i].Data != nil {
			out[i].Data = append([]byte(nil), in[i].Data...)
		}
	}
	return out
}
