package lsm

import (
	"bytes"
	"fmt"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/iter"
)

// Iterator walks the keys in [lower, upper) as of a fixed sequence number.
// It holds a reference to the tables it reads, so later flushes and
// compactions do not change what it returns. Close it when done.
type Iterator struct {
	db           *DB
	v            *version
	it           *iter.Merging
	seq          uint64
	lower, upper []byte

	key, value []byte
	valid      bool
	err        error
	skip       []byte // user key already returned or skipped
	hasSkip    bool
	closed     bool
}

// NewIterator returns an iterator over the keys in [lower, upper) as of now.
// A nil bound is open.
func (db *DB) NewIterator(lower, upper []byte) *Iterator {
	return db.newIterator(lower, upper, db.lastSeq.Load())
}

func (db *DB) newIterator(lower, upper []byte, seq uint64) *Iterator {
	it := &Iterator{db: db, seq: seq, lower: clone(lower), upper: clone(upper)}
	mem, imms, v, err := db.acquire()
	if err != nil {
		it.err = err
		return it
	}
	it.v = v
	if it.it, err = db.newMergedIterator(mem, imms, v); err != nil {
		it.err = err
	}
	return it
}

// First positions the iterator at the first key at or after lower.
func (it *Iterator) First() {
	if it.it == nil {
		return
	}
	if it.lower != nil {
		it.it.SeekGE(base.SearchKey(it.lower, base.MaxSeq))
	} else {
		it.it.First()
	}
	it.hasSkip = false
	it.findNext()
}

// Seek positions the iterator at the first key at or after key.
func (it *Iterator) Seek(key []byte) {
	if it.it == nil {
		return
	}
	if it.lower != nil && bytes.Compare(key, it.lower) < 0 {
		key = it.lower
	}
	it.it.SeekGE(base.SearchKey(key, base.MaxSeq))
	it.hasSkip = false
	it.findNext()
}

// Next moves to the next key.
func (it *Iterator) Next() {
	if !it.valid {
		return
	}
	it.it.Next()
	it.findNext()
}

// findNext moves to the newest visible version of the next user key that
// is not deleted.
func (it *Iterator) findNext() {
	it.valid = false
	for ; it.it.Valid(); it.it.Next() {
		ukey, seq, kind, ok := base.ParseKey(it.it.Key())
		if !ok {
			it.err = fmt.Errorf("%w: invalid internal key", base.ErrCorrupt)
			return
		}
		if it.upper != nil && bytes.Compare(ukey, it.upper) >= 0 {
			return
		}
		if seq > it.seq || (it.hasSkip && bytes.Equal(ukey, it.skip)) {
			continue
		}
		it.skip = append(it.skip[:0], ukey...)
		it.hasSkip = true
		if kind == base.KindDelete {
			continue
		}
		it.key = append(it.key[:0], ukey...)
		it.value = append(it.value[:0], it.it.Value()...)
		it.valid = true
		return
	}
	if err := it.it.Err(); err != nil {
		it.err = err
	}
}

// Valid reports whether the iterator is positioned at a key.
func (it *Iterator) Valid() bool { return it.valid }

// Key returns the current key. It is valid until the next call that moves
// the iterator.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value, valid until the iterator moves.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the error, if any, that stopped the iteration.
func (it *Iterator) Err() error { return it.err }

// Close releases the tables the iterator holds.
func (it *Iterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed, it.valid = true, false
	if it.it != nil {
		it.it.Close()
	}
	if it.v != nil {
		it.db.release(it.v)
	}
	return it.err
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}
