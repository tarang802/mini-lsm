// Package memtable implements the in-memory table as a skip list of internal
// keys.
package memtable

import (
	"bytes"
	"sync/atomic"

	"github.com/tarang802/mini-lsm/internal/base"
)

const (
	maxHeight = 12
	// nodeOverhead approximates the per-entry memory beyond key and value.
	nodeOverhead = 48
)

type node struct {
	key   []byte // internal key
	value []byte
	next  []atomic.Pointer[node]
}

// Memtable is a skip list. Add must be called by one goroutine at a time;
// Get and iterators may run concurrently with Add and never block. A reader
// sees each entry either completely or not at all.
type Memtable struct {
	head   *node
	height atomic.Int32
	size   atomic.Int64
	rnd    uint64
}

// New returns an empty memtable.
func New() *Memtable {
	m := &Memtable{
		head: &node{next: make([]atomic.Pointer[node], maxHeight)},
		rnd:  0x9e3779b97f4a7c15,
	}
	m.height.Store(1)
	return m
}

func (m *Memtable) randomHeight() int {
	h := 1
	for h < maxHeight {
		m.rnd ^= m.rnd << 13
		m.rnd ^= m.rnd >> 7
		m.rnd ^= m.rnd << 17
		if m.rnd&3 != 0 {
			break
		}
		h++
	}
	return h
}

// findGE returns the first node whose key is >= key. If prev is non-nil it
// receives, for each level, the last node before that position.
func (m *Memtable) findGE(key []byte, prev *[maxHeight]*node) *node {
	x := m.head
	level := int(m.height.Load()) - 1
	for {
		next := x.next[level].Load()
		if next != nil && base.Compare(next.key, key) < 0 {
			x = next
			continue
		}
		if prev != nil {
			prev[level] = x
		}
		if level == 0 {
			return next
		}
		level--
	}
}

// Add inserts an entry. The key and value are copied.
func (m *Memtable) Add(seq uint64, kind base.Kind, ukey, value []byte) {
	ik := base.MakeKey(ukey, seq, kind)
	var prev [maxHeight]*node
	m.findGE(ik, &prev)
	h := m.randomHeight()
	if cur := int(m.height.Load()); h > cur {
		for i := cur; i < h; i++ {
			prev[i] = m.head
		}
		m.height.Store(int32(h))
	}
	n := &node{key: ik, value: append([]byte(nil), value...), next: make([]atomic.Pointer[node], h)}
	for i := 0; i < h; i++ {
		n.next[i].Store(prev[i].next[i].Load())
		prev[i].next[i].Store(n)
	}
	m.size.Add(int64(len(ik) + len(value) + nodeOverhead))
}

// Get returns the newest entry for ukey with a sequence number at or below
// seq. The returned value must not be modified.
func (m *Memtable) Get(ukey []byte, seq uint64) (value []byte, kind base.Kind, found bool) {
	n := m.findGE(base.SearchKey(ukey, seq), nil)
	if n == nil || !bytes.Equal(base.UserKey(n.key), ukey) {
		return nil, 0, false
	}
	_, _, kind, _ = base.ParseKey(n.key)
	return n.value, kind, true
}

// ApproximateSize returns the memory used by the entries, in bytes.
func (m *Memtable) ApproximateSize() int64 { return m.size.Load() }

// Empty reports whether the memtable has no entries.
func (m *Memtable) Empty() bool { return m.head.next[0].Load() == nil }

// NewIterator returns an iterator over the memtable.
func (m *Memtable) NewIterator() *Iterator { return &Iterator{m: m} }

// Iterator walks a memtable in internal key order.
type Iterator struct {
	m *Memtable
	n *node
}

func (it *Iterator) First()            { it.n = it.m.head.next[0].Load() }
func (it *Iterator) SeekGE(key []byte) { it.n = it.m.findGE(key, nil) }
func (it *Iterator) Next()             { it.n = it.n.next[0].Load() }
func (it *Iterator) Valid() bool       { return it.n != nil }
func (it *Iterator) Key() []byte       { return it.n.key }
func (it *Iterator) Value() []byte     { return it.n.value }
func (it *Iterator) Err() error        { return nil }
func (it *Iterator) Close() error      { return nil }
