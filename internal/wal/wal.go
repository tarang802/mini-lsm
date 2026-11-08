// Package wal implements the write-ahead log. Each record is framed as
//
//	crc32c | length | type | sequence | key length | value length | key | value
//
// using fixed-width little-endian integers (4, 4, 1, 8, 4 and 4 bytes). length
// counts every byte after the length field; the checksum covers the length
// field through the end of the value.
package wal

import (
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

const (
	frameLen  = 4 + 4         // crc + length
	fixedBody = 1 + 8 + 4 + 4 // type + sequence + key length + value length
	// HeaderLen is the size of a record with an empty key and value.
	HeaderLen = frameLen + fixedBody
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Record is one logged write.
type Record struct {
	Kind  base.Kind
	Seq   uint64
	Key   []byte
	Value []byte
}

// Append appends the encoding of r to dst.
func Append(dst []byte, r Record) []byte {
	body := fixedBody + len(r.Key) + len(r.Value)
	start := len(dst)
	dst = append(dst, make([]byte, frameLen+body)...)
	b := dst[start:]
	binary.LittleEndian.PutUint32(b[4:], uint32(body))
	b[8] = byte(r.Kind)
	binary.LittleEndian.PutUint64(b[9:], r.Seq)
	binary.LittleEndian.PutUint32(b[17:], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(b[21:], uint32(len(r.Value)))
	copy(b[HeaderLen:], r.Key)
	copy(b[HeaderLen+len(r.Key):], r.Value)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))
	return dst
}

// Decode parses the record at the front of buf. ok is false unless buf starts
// with a complete record whose checksum, lengths and type are all valid. The
// returned key and value alias buf.
func Decode(buf []byte) (r Record, n int, ok bool) {
	if len(buf) < HeaderLen {
		return Record{}, 0, false
	}
	body := binary.LittleEndian.Uint32(buf[4:])
	if body < fixedBody || uint64(body) > uint64(len(buf)-frameLen) {
		return Record{}, 0, false
	}
	n = frameLen + int(body)
	if crc32.Checksum(buf[4:n], crcTable) != binary.LittleEndian.Uint32(buf) {
		return Record{}, 0, false
	}
	kind := base.Kind(buf[8])
	klen := binary.LittleEndian.Uint32(buf[17:])
	vlen := binary.LittleEndian.Uint32(buf[21:])
	if kind > base.KindPut || uint64(klen)+uint64(vlen) != uint64(body-fixedBody) {
		return Record{}, 0, false
	}
	k := HeaderLen + int(klen)
	return Record{
		Kind:  kind,
		Seq:   binary.LittleEndian.Uint64(buf[9:]),
		Key:   buf[HeaderLen:k],
		Value: buf[k:n],
	}, n, true
}

// Writer appends records to a log file.
type Writer struct {
	f    vfs.File
	buf  []byte
	size int64
}

// NewWriter returns a Writer that appends to f.
func NewWriter(f vfs.File) *Writer { return &Writer{f: f} }

// Add appends recs with a single write call and returns the bytes written.
// It does not sync.
func (w *Writer) Add(recs []Record) (int, error) {
	w.buf = w.buf[:0]
	for _, r := range recs {
		w.buf = Append(w.buf, r)
	}
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	return n, err
}

// Sync makes every added record durable.
func (w *Writer) Sync() error { return w.f.Sync() }

// Size returns the number of bytes written to the log.
func (w *Writer) Size() int64 { return w.size }

// Close closes the log file without syncing it.
func (w *Writer) Close() error { return w.f.Close() }

// Replay calls fn for each record in the named log, in order, and stops at the
// first record that is incomplete or invalid. If it stops before the end of
// the file, the log is truncated (durably) to the end of the last good record,
// so the bad bytes are never read again. truncated reports whether that
// happened. Errors from fn or from the filesystem are returned as is.
func Replay(fs vfs.FS, name string, fn func(Record) error) (truncated bool, err error) {
	f, err := fs.Open(name)
	if err != nil {
		return false, err
	}
	data, err := io.ReadAll(f)
	f.Close()
	if err != nil {
		return false, err
	}
	off := 0
	for off < len(data) {
		r, n, ok := Decode(data[off:])
		if !ok {
			break
		}
		if err := fn(r); err != nil {
			return false, err
		}
		off += n
	}
	if off == len(data) {
		return false, nil
	}
	if err := fs.Truncate(name, int64(off)); err != nil {
		return false, err
	}
	return true, nil
}
