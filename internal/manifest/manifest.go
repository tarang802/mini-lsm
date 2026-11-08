// Package manifest encodes the version edits that make up the manifest, the
// log of which tables exist at which level.
//
// Each record in the manifest is framed as crc32c | length | edit, where the
// checksum covers the length and the edit. An edit is a sequence of tagged
// fields encoded with uvarints.
package manifest

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

const (
	tagLogNumber = 1
	tagNextFile  = 2
	tagLastSeq   = 3
	tagDeleted   = 4
	tagAdded     = 5
)

// MaxLevels bounds the level numbers an edit may carry.
const MaxLevels = 16

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// FileEntry describes a table added at a level.
type FileEntry struct {
	Level                   int
	Num, Size               uint64
	Smallest, Largest       []byte // internal keys
	SmallestSeq, LargestSeq uint64
}

// DeletedFile names a table removed from a level.
type DeletedFile struct {
	Level int
	Num   uint64
}

// Edit is one atomic change to the set of tables.
type Edit struct {
	LogNumber, NextFile, LastSeq          uint64
	HasLogNumber, HasNextFile, HasLastSeq bool

	Deleted []DeletedFile
	Added   []FileEntry
}

func (e *Edit) SetLogNumber(n uint64) { e.LogNumber, e.HasLogNumber = n, true }
func (e *Edit) SetNextFile(n uint64)  { e.NextFile, e.HasNextFile = n, true }
func (e *Edit) SetLastSeq(n uint64)   { e.LastSeq, e.HasLastSeq = n, true }

// Encode returns the edit's encoding, without framing.
func (e *Edit) Encode() []byte {
	var b []byte
	u := func(v uint64) { b = binary.AppendUvarint(b, v) }
	bs := func(v []byte) { u(uint64(len(v))); b = append(b, v...) }
	if e.HasLogNumber {
		u(tagLogNumber)
		u(e.LogNumber)
	}
	if e.HasNextFile {
		u(tagNextFile)
		u(e.NextFile)
	}
	if e.HasLastSeq {
		u(tagLastSeq)
		u(e.LastSeq)
	}
	for _, d := range e.Deleted {
		u(tagDeleted)
		u(uint64(d.Level))
		u(d.Num)
	}
	for _, f := range e.Added {
		u(tagAdded)
		u(uint64(f.Level))
		u(f.Num)
		u(f.Size)
		u(f.SmallestSeq)
		u(f.LargestSeq)
		bs(f.Smallest)
		bs(f.Largest)
	}
	return b
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = fmt.Errorf("%w: truncated manifest edit", base.ErrCorrupt)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) level() int {
	l := d.uvarint()
	if d.err == nil && l >= MaxLevels {
		d.err = fmt.Errorf("%w: manifest edit names level %d", base.ErrCorrupt, l)
	}
	return int(l)
}

func (d *decoder) key() []byte {
	n := d.uvarint()
	if d.err == nil && (n > uint64(len(d.b)) || n < base.TrailerLen) {
		d.err = fmt.Errorf("%w: bad key in manifest edit", base.ErrCorrupt)
	}
	if d.err != nil {
		return nil
	}
	k := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return k
}

// DecodeEdit parses an edit produced by Encode.
func DecodeEdit(b []byte) (*Edit, error) {
	d := &decoder{b: b}
	e := &Edit{}
	for len(d.b) > 0 && d.err == nil {
		switch tag := d.uvarint(); tag {
		case tagLogNumber:
			e.SetLogNumber(d.uvarint())
		case tagNextFile:
			e.SetNextFile(d.uvarint())
		case tagLastSeq:
			e.SetLastSeq(d.uvarint())
		case tagDeleted:
			e.Deleted = append(e.Deleted, DeletedFile{Level: d.level(), Num: d.uvarint()})
		case tagAdded:
			f := FileEntry{Level: d.level(), Num: d.uvarint(), Size: d.uvarint(), SmallestSeq: d.uvarint(), LargestSeq: d.uvarint()}
			f.Smallest, f.Largest = d.key(), d.key()
			if d.err == nil && base.Compare(f.Smallest, f.Largest) > 0 {
				d.err = fmt.Errorf("%w: table %d has smallest key after largest", base.ErrCorrupt, f.Num)
			}
			e.Added = append(e.Added, f)
		default:
			if d.err == nil {
				d.err = fmt.Errorf("%w: unknown manifest tag %d", base.ErrCorrupt, tag)
			}
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	return e, nil
}

// Writer appends edits to a manifest file.
type Writer struct {
	f    vfs.File
	size int64
}

// NewWriter returns a Writer appending to f.
func NewWriter(f vfs.File) *Writer { return &Writer{f: f} }

// Append writes one framed edit and syncs the file. It returns the number of
// bytes written.
func (w *Writer) Append(e *Edit) (int, error) {
	body := e.Encode()
	rec := make([]byte, 8, 8+len(body))
	binary.LittleEndian.PutUint32(rec[4:], uint32(len(body)))
	rec = append(rec, body...)
	binary.LittleEndian.PutUint32(rec, crc32.Checksum(rec[4:], crcTable))
	n, err := w.f.Write(rec)
	w.size += int64(n)
	if err != nil {
		return n, err
	}
	return n, w.f.Sync()
}

// Size returns the bytes written so far.
func (w *Writer) Size() int64 { return w.size }

// Close closes the manifest file.
func (w *Writer) Close() error { return w.f.Close() }

// ReadEdits decodes every edit in a manifest. An incomplete record at the end
// is ignored: it is an edit whose write never finished, so the change it
// describes never took effect. A complete record with a bad checksum, or one
// that does not decode, is corruption.
func ReadEdits(data []byte) ([]*Edit, error) {
	var edits []*Edit
	for off := 0; off < len(data); {
		rest := data[off:]
		if len(rest) < 8 {
			break
		}
		n := binary.LittleEndian.Uint32(rest[4:])
		if uint64(n) > uint64(len(rest)-8) {
			break
		}
		rec := rest[:8+n]
		if crc32.Checksum(rec[4:], crcTable) != binary.LittleEndian.Uint32(rec) {
			return nil, fmt.Errorf("%w: manifest record at offset %d: checksum mismatch", base.ErrCorrupt, off)
		}
		e, err := DecodeEdit(rec[8:])
		if err != nil {
			return nil, fmt.Errorf("manifest record at offset %d: %w", off, err)
		}
		edits = append(edits, e)
		off += len(rec)
	}
	return edits, nil
}
