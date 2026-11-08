// Package sstable reads and writes immutable sorted tables.
//
// A table is a sequence of blocks followed by a fixed-size footer:
//
//	data block 0 | ... | data block n | index block | filter block | footer
//
// Every block ends with a crc32c of its contents. Data blocks hold entries
// (uvarint key length, uvarint value length, internal key, value) and are cut
// once they reach the target block size. The index block holds one entry per
// data block: its first internal key, mapped to the block's offset and size.
// The filter block is a Bloom filter over the table's user keys. The footer is
//
//	index offset | index size | filter offset | filter size | magic | crc32c
//
// with 8-byte offsets, sizes and magic, and a checksum over the first 40 bytes.
package sstable

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/tarang802/mini-lsm/internal/base"
)

const (
	magic     = 0x6d696e696c736d31 // "minilsm1"
	footerLen = 5*8 + 4
	crcLen    = 4
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

func appendEntry(dst, key, value []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(key)))
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	dst = append(dst, key...)
	return append(dst, value...)
}

// decodeEntry parses the entry at the front of b. ok is false if b does not
// start with a well-formed entry.
func decodeEntry(b []byte) (key, value []byte, n int, ok bool) {
	klen, n1 := binary.Uvarint(b)
	if n1 <= 0 {
		return nil, nil, 0, false
	}
	vlen, n2 := binary.Uvarint(b[n1:])
	if n2 <= 0 {
		return nil, nil, 0, false
	}
	off := n1 + n2
	rest := uint64(len(b) - off)
	if klen > rest || vlen > rest-klen {
		return nil, nil, 0, false
	}
	k := off + int(klen)
	n = k + int(vlen)
	return b[off:k], b[k:n], n, true
}

// sealBlock appends the checksum of b to it.
func sealBlock(b []byte) []byte {
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

// checkBlock verifies a sealed block and returns its contents.
func checkBlock(b []byte, what string, off uint64) ([]byte, error) {
	if len(b) < crcLen {
		return nil, fmt.Errorf("%w: %s at offset %d is %d bytes", base.ErrCorrupt, what, off, len(b))
	}
	body := b[:len(b)-crcLen]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(b[len(body):]) {
		return nil, fmt.Errorf("%w: %s at offset %d: checksum mismatch", base.ErrCorrupt, what, off)
	}
	return body, nil
}

type handle struct{ off, size uint64 }

type footer struct{ index, filter handle }

func (f footer) encode() []byte {
	b := make([]byte, 0, footerLen)
	b = binary.LittleEndian.AppendUint64(b, f.index.off)
	b = binary.LittleEndian.AppendUint64(b, f.index.size)
	b = binary.LittleEndian.AppendUint64(b, f.filter.off)
	b = binary.LittleEndian.AppendUint64(b, f.filter.size)
	b = binary.LittleEndian.AppendUint64(b, magic)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func decodeFooter(b []byte) (footer, error) {
	if len(b) != footerLen {
		return footer{}, fmt.Errorf("%w: footer is %d bytes", base.ErrCorrupt, len(b))
	}
	if crc32.Checksum(b[:footerLen-crcLen], crcTable) != binary.LittleEndian.Uint32(b[footerLen-crcLen:]) {
		return footer{}, fmt.Errorf("%w: footer checksum mismatch", base.ErrCorrupt)
	}
	if binary.LittleEndian.Uint64(b[32:]) != magic {
		return footer{}, fmt.Errorf("%w: bad magic number", base.ErrCorrupt)
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(b[i*8:]) }
	return footer{index: handle{u(0), u(1)}, filter: handle{u(2), u(3)}}, nil
}

type indexEntry struct {
	first []byte // first internal key in the block
	h     handle
}

func decodeIndex(b []byte, dataEnd uint64) ([]indexEntry, error) {
	var entries []indexEntry
	var next uint64
	for len(b) > 0 {
		key, value, n, ok := decodeEntry(b)
		if !ok || len(key) < base.TrailerLen {
			return nil, fmt.Errorf("%w: malformed index entry", base.ErrCorrupt)
		}
		off, n1 := binary.Uvarint(value)
		if n1 <= 0 {
			return nil, fmt.Errorf("%w: malformed index handle", base.ErrCorrupt)
		}
		size, n2 := binary.Uvarint(value[n1:])
		if n2 <= 0 || n1+n2 != len(value) {
			return nil, fmt.Errorf("%w: malformed index handle", base.ErrCorrupt)
		}
		h := handle{off, size}
		// Blocks are written back to back, so each must start where the
		// previous one ended and stay inside the data region.
		if h.off != next || h.size < crcLen || h.size > dataEnd-h.off {
			return nil, fmt.Errorf("%w: index points outside the data region", base.ErrCorrupt)
		}
		if len(entries) > 0 && base.Compare(entries[len(entries)-1].first, key) >= 0 {
			return nil, fmt.Errorf("%w: index keys out of order", base.ErrCorrupt)
		}
		next = h.off + h.size
		entries = append(entries, indexEntry{first: key, h: h})
		b = b[n:]
	}
	if next != dataEnd {
		return nil, fmt.Errorf("%w: index does not cover the data region", base.ErrCorrupt)
	}
	return entries, nil
}
