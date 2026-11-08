// Package iter defines the iterator interface shared by memtables, tables and
// the database, and a merging iterator over several of them.
package iter

import (
	"container/heap"

	"github.com/tarang802/mini-lsm/internal/base"
)

// Iterator walks internal keys in base.Compare order. Key and Value are only
// valid until the next positioning call.
type Iterator interface {
	First()
	// SeekGE positions at the first key >= key.
	SeekGE(key []byte)
	Next()
	Valid() bool
	Key() []byte
	Value() []byte
	// Err returns the error that made the iterator invalid, if any.
	Err() error
	Close() error
}

// Merging yields the union of its children in order. Children must not
// contain equal internal keys (sequence numbers make every entry unique).
type Merging struct {
	children []Iterator
	h        iterHeap
	err      error
}

// NewMerging returns an iterator over the union of children.
func NewMerging(children ...Iterator) *Merging {
	return &Merging{children: children}
}

func (m *Merging) reset(position func(Iterator)) {
	m.h = m.h[:0]
	m.err = nil
	for _, c := range m.children {
		position(c)
		if c.Valid() {
			m.h = append(m.h, c)
		} else if err := c.Err(); err != nil && m.err == nil {
			m.err = err
		}
	}
	heap.Init(&m.h)
}

func (m *Merging) First()            { m.reset(func(c Iterator) { c.First() }) }
func (m *Merging) SeekGE(key []byte) { m.reset(func(c Iterator) { c.SeekGE(key) }) }

func (m *Merging) Next() {
	if !m.Valid() {
		return
	}
	top := m.h[0]
	top.Next()
	if top.Valid() {
		heap.Fix(&m.h, 0)
		return
	}
	if err := top.Err(); err != nil {
		m.err = err
	}
	heap.Pop(&m.h)
}

func (m *Merging) Valid() bool   { return m.err == nil && len(m.h) > 0 }
func (m *Merging) Key() []byte   { return m.h[0].Key() }
func (m *Merging) Value() []byte { return m.h[0].Value() }
func (m *Merging) Err() error    { return m.err }

func (m *Merging) Close() error {
	var first error
	for _, c := range m.children {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

type iterHeap []Iterator

func (h iterHeap) Len() int           { return len(h) }
func (h iterHeap) Less(i, j int) bool { return base.Compare(h[i].Key(), h[j].Key()) < 0 }
func (h iterHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)        { *h = append(*h, x.(Iterator)) }
func (h *iterHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// Slice is an Iterator over a sorted slice of entries. It is meant for tests.
type Slice struct {
	Keys, Values [][]byte
	pos          int
}

func (s *Slice) First() { s.pos = 0 }
func (s *Slice) SeekGE(key []byte) {
	s.pos = 0
	for s.pos < len(s.Keys) && base.Compare(s.Keys[s.pos], key) < 0 {
		s.pos++
	}
}
func (s *Slice) Next()         { s.pos++ }
func (s *Slice) Valid() bool   { return s.pos < len(s.Keys) }
func (s *Slice) Key() []byte   { return s.Keys[s.pos] }
func (s *Slice) Value() []byte { return s.Values[s.pos] }
func (s *Slice) Err() error    { return nil }
func (s *Slice) Close() error  { return nil }
