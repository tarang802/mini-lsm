// Package base holds the internal key format and the error values shared by
// the engine's packages.
//
// An internal key is a user key followed by an 8-byte little-endian trailer
// holding sequence<<8 | kind. Internal keys sort by user key ascending, then
// by trailer descending, so the newest version of a key comes first.
package base

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// ErrCorrupt marks data that failed a checksum or could not be decoded.
var ErrCorrupt = errors.New("lsm: corruption")

// Kind says whether an entry is a value or a deletion marker (tombstone).
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// MaxSeq is the largest sequence number that fits in a trailer.
const MaxSeq = 1<<56 - 1

// TrailerLen is the length of the sequence/kind suffix of an internal key.
const TrailerLen = 8

// MakeKey returns a new internal key.
func MakeKey(ukey []byte, seq uint64, kind Kind) []byte {
	return AppendKey(make([]byte, 0, len(ukey)+TrailerLen), ukey, seq, kind)
}

// AppendKey appends an internal key to dst.
func AppendKey(dst, ukey []byte, seq uint64, kind Kind) []byte {
	dst = append(dst, ukey...)
	return binary.LittleEndian.AppendUint64(dst, seq<<8|uint64(kind))
}

// SearchKey returns the internal key that sorts before every entry for ukey
// with a sequence number at or below seq.
func SearchKey(ukey []byte, seq uint64) []byte { return MakeKey(ukey, seq, KindPut) }

// UserKey returns the user key part of a valid internal key.
func UserKey(ik []byte) []byte { return ik[:len(ik)-TrailerLen] }

// ParseKey splits an internal key. ok is false if ik is too short or carries
// an unknown kind.
func ParseKey(ik []byte) (ukey []byte, seq uint64, kind Kind, ok bool) {
	if len(ik) < TrailerLen {
		return nil, 0, 0, false
	}
	t := binary.LittleEndian.Uint64(ik[len(ik)-TrailerLen:])
	kind = Kind(t & 0xff)
	if kind > KindPut {
		return nil, 0, 0, false
	}
	return ik[:len(ik)-TrailerLen], t >> 8, kind, true
}

// Compare orders internal keys: user key ascending, then newest first.
func Compare(a, b []byte) int {
	if c := bytes.Compare(UserKey(a), UserKey(b)); c != 0 {
		return c
	}
	ta := binary.LittleEndian.Uint64(a[len(a)-TrailerLen:])
	tb := binary.LittleEndian.Uint64(b[len(b)-TrailerLen:])
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return 1
	}
	return 0
}
