package sstable

import (
	"fmt"
	"io"
	"sort"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/bloom"
	"github.com/tarang802/mini-lsm/vfs"
)

// Reader reads a table. Opening a table verifies the footer, index and filter;
// each data block is verified every time it is read. A Reader is safe for
// concurrent use.
type Reader struct {
	f      vfs.File
	name   string
	index  []indexEntry
	filter []byte
}

// Open reads and verifies the footer, index and filter of the table in f.
// name is used in error messages. The Reader takes ownership of f.
func Open(f vfs.File, name string) (*Reader, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerLen {
		return nil, fmt.Errorf("%w: table %s is %d bytes", base.ErrCorrupt, name, size)
	}
	fb := make([]byte, footerLen)
	if _, err := f.ReadAt(fb, size-footerLen); err != nil {
		return nil, err
	}
	ft, err := decodeFooter(fb)
	if err != nil {
		return nil, fmt.Errorf("table %s: %w", name, err)
	}
	end := uint64(size - footerLen)
	// The index is followed directly by the filter, which ends at the footer.
	if ft.filter.off > end || ft.filter.size != end-ft.filter.off ||
		ft.index.off > ft.filter.off || ft.index.size != ft.filter.off-ft.index.off {
		return nil, fmt.Errorf("%w: table %s: footer handles out of range", base.ErrCorrupt, name)
	}
	r := &Reader{f: f, name: name}
	idx, err := r.readBlock(ft.index, "index block")
	if err != nil {
		return nil, err
	}
	if r.index, err = decodeIndex(idx, ft.index.off); err != nil {
		return nil, fmt.Errorf("table %s: %w", name, err)
	}
	if r.filter, err = r.readBlock(ft.filter, "filter block"); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Reader) readBlock(h handle, what string) ([]byte, error) {
	b := make([]byte, h.size)
	if _, err := r.f.ReadAt(b, int64(h.off)); err != nil && err != io.EOF {
		return nil, err
	}
	body, err := checkBlock(b, what, h.off)
	if err != nil {
		return nil, fmt.Errorf("table %s: %w", r.name, err)
	}
	return body, nil
}

// MayContain reports whether the table's filter admits ukey.
func (r *Reader) MayContain(ukey []byte) bool { return bloom.MayContain(r.filter, ukey) }

// Close closes the underlying file.
func (r *Reader) Close() error { return r.f.Close() }

// NewIterator returns an iterator over the table.
func (r *Reader) NewIterator() *Iter { return &Iter{r: r, block: -1} }

// Iter walks a table's entries. BlocksLoaded counts the data blocks it read.
type Iter struct {
	r            *Reader
	block        int
	data         []byte
	pos          int
	key, value   []byte
	valid        bool
	err          error
	BlocksLoaded int
}

func (it *Iter) load(i int) bool {
	if it.err != nil || i >= len(it.r.index) {
		it.valid = false
		return false
	}
	data, err := it.r.readBlock(it.r.index[i].h, fmt.Sprintf("data block %d", i))
	if err != nil {
		it.err, it.valid = err, false
		return false
	}
	it.block, it.data, it.pos = i, data, 0
	it.BlocksLoaded++
	return true
}

// advance moves to the next entry, loading later blocks as needed.
func (it *Iter) advance() bool {
	for it.pos >= len(it.data) {
		if !it.load(it.block + 1) {
			return false
		}
	}
	k, v, n, ok := decodeEntry(it.data[it.pos:])
	if !ok || len(k) < base.TrailerLen {
		it.err = fmt.Errorf("%w: table %s: malformed entry in data block %d", base.ErrCorrupt, it.r.name, it.block)
		it.valid = false
		return false
	}
	it.key, it.value, it.pos, it.valid = k, v, it.pos+n, true
	return true
}

func (it *Iter) First() {
	it.block, it.data, it.pos = -1, nil, 0
	it.advance()
}

func (it *Iter) SeekGE(key []byte) {
	idx := it.r.index
	i := sort.Search(len(idx), func(i int) bool { return base.Compare(idx[i].first, key) > 0 }) - 1
	if !it.load(max(i, 0)) {
		return
	}
	for it.advance() {
		if base.Compare(it.key, key) >= 0 {
			return
		}
	}
}

func (it *Iter) Next() {
	if it.valid {
		it.advance()
	}
}

func (it *Iter) Valid() bool   { return it.valid }
func (it *Iter) Key() []byte   { return it.key }
func (it *Iter) Value() []byte { return it.value }
func (it *Iter) Err() error    { return it.err }
func (it *Iter) Close() error  { return nil }
