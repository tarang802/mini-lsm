package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/bloom"
	"github.com/tarang802/mini-lsm/vfs"
)

// DefaultBlockSize is the target size of a data block before its checksum.
// See docs/adr/0002-block-size.md.
const DefaultBlockSize = 4096

// WriterOptions configures a table writer.
type WriterOptions struct {
	BlockSize int // target data block size; 0 means DefaultBlockSize
	// BloomBitsPerKey sizes the filter; 0 or less writes an empty filter
	// block, which matches every key.
	BloomBitsPerKey int
}

// Meta describes a finished table.
type Meta struct {
	Size                    uint64
	Smallest, Largest       []byte // internal keys
	SmallestSeq, LargestSeq uint64
	Entries                 int
}

// Writer builds a table from entries added in internal key order.
type Writer struct {
	f          vfs.File
	opts       WriterOptions
	off        uint64
	block      []byte
	blockFirst []byte
	index      []byte
	hashes     []uint64
	lastUser   []byte
	meta       Meta
	err        error
}

// NewWriter returns a Writer that writes a table to f.
func NewWriter(f vfs.File, opts WriterOptions) *Writer {
	if opts.BlockSize <= 0 {
		opts.BlockSize = DefaultBlockSize
	}
	return &Writer{f: f, opts: opts}
}

// Add appends an entry. Keys must be strictly increasing internal keys.
func (w *Writer) Add(ikey, value []byte) error {
	if w.err != nil {
		return w.err
	}
	ukey, seq, _, ok := base.ParseKey(ikey)
	if !ok {
		return fmt.Errorf("sstable: invalid internal key %q", ikey)
	}
	if w.meta.Entries > 0 && base.Compare(ikey, w.meta.Largest) <= 0 {
		return errors.New("sstable: keys added out of order")
	}
	if len(w.block) == 0 {
		w.blockFirst = append(w.blockFirst[:0], ikey...)
	}
	w.block = appendEntry(w.block, ikey, value)
	if w.meta.Entries == 0 || !bytes.Equal(ukey, w.lastUser) {
		w.hashes = append(w.hashes, bloom.Hash(ukey))
		w.lastUser = append(w.lastUser[:0], ukey...)
	}
	if w.meta.Entries == 0 {
		w.meta.Smallest = append([]byte(nil), ikey...)
		w.meta.SmallestSeq, w.meta.LargestSeq = seq, seq
	}
	w.meta.Largest = append(w.meta.Largest[:0], ikey...)
	w.meta.SmallestSeq = min(w.meta.SmallestSeq, seq)
	w.meta.LargestSeq = max(w.meta.LargestSeq, seq)
	w.meta.Entries++
	if len(w.block) >= w.opts.BlockSize {
		return w.flushBlock()
	}
	return nil
}

// EstimatedSize returns the table size so far, counting the open block.
func (w *Writer) EstimatedSize() uint64 { return w.off + uint64(len(w.block)) }

func (w *Writer) write(b []byte) (handle, error) {
	h := handle{w.off, uint64(len(b))}
	n, err := w.f.Write(b)
	w.off += uint64(n)
	if err != nil {
		w.err = err
	}
	return h, err
}

func (w *Writer) flushBlock() error {
	h, err := w.write(sealBlock(w.block))
	if err != nil {
		return err
	}
	var v []byte
	v = binary.AppendUvarint(v, h.off)
	v = binary.AppendUvarint(v, h.size)
	w.index = appendEntry(w.index, w.blockFirst, v)
	w.block = w.block[:0]
	return nil
}

// Finish writes the index, filter and footer and syncs the file. It does not
// close the file.
func (w *Writer) Finish() (Meta, error) {
	if w.err != nil {
		return Meta{}, w.err
	}
	if len(w.block) > 0 {
		if err := w.flushBlock(); err != nil {
			return Meta{}, err
		}
	}
	var ft footer
	var err error
	if ft.index, err = w.write(sealBlock(w.index)); err != nil {
		return Meta{}, err
	}
	if ft.filter, err = w.write(sealBlock(bloom.Build(w.hashes, w.opts.BloomBitsPerKey))); err != nil {
		return Meta{}, err
	}
	if _, err := w.write(ft.encode()); err != nil {
		return Meta{}, err
	}
	if err := w.f.Sync(); err != nil {
		w.err = err
		return Meta{}, err
	}
	w.meta.Size = w.off
	return w.meta, nil
}
