package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

type entry struct {
	key   []byte
	value []byte
}

func entries(n int) []entry {
	var out []entry
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("key-%05d", i))
		out = append(out, entry{base.MakeKey(k, uint64(2*n-i), base.KindPut), bytes.Repeat([]byte{byte(i)}, 40)})
		if i%10 == 0 { // an older version of the same key
			out = append(out, entry{base.MakeKey(k, uint64(i+1), base.KindDelete), nil})
		}
	}
	return out
}

func writeTable(t *testing.T, fs *vfs.FaultFS, es []entry, opts WriterOptions) Meta {
	t.Helper()
	f, err := fs.Create("t.sst")
	if err != nil {
		t.Fatal(err)
	}
	w := NewWriter(f, opts)
	for _, e := range es {
		if err := w.Add(e.key, e.value); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

func open(t *testing.T, fs *vfs.FaultFS) *Reader {
	t.Helper()
	f, _ := fs.Open("t.sst")
	r, err := Open(f, "t.sst")
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRoundTrip(t *testing.T) {
	fs := vfs.NewFaultFS()
	es := entries(1000)
	meta := writeTable(t, fs, es, WriterOptions{BloomBitsPerKey: 10})
	if meta.Entries != len(es) || !bytes.Equal(meta.Smallest, es[0].key) || !bytes.Equal(meta.Largest, es[len(es)-1].key) {
		t.Fatalf("meta = %+v", meta)
	}
	r := open(t, fs)
	if len(r.index) < 10 {
		t.Fatalf("expected many 4 KB blocks, got %d", len(r.index))
	}
	it := r.NewIterator()
	i := 0
	for it.First(); it.Valid(); it.Next() {
		if !bytes.Equal(it.Key(), es[i].key) || !bytes.Equal(it.Value(), es[i].value) {
			t.Fatalf("entry %d differs", i)
		}
		i++
	}
	if it.Err() != nil || i != len(es) {
		t.Fatalf("iterated %d entries, err %v", i, it.Err())
	}
	for _, e := range es {
		it.SeekGE(e.key)
		if !it.Valid() || !bytes.Equal(it.Key(), e.key) {
			t.Fatalf("SeekGE(%q) missed", e.key)
		}
		if !r.MayContain(base.UserKey(e.key)) {
			t.Fatalf("filter excluded %q", e.key)
		}
	}
	it.SeekGE(base.SearchKey([]byte("key-00010~"), base.MaxSeq))
	if !it.Valid() || string(base.UserKey(it.Key())) != "key-00011" {
		t.Fatal("SeekGE between keys landed in the wrong place")
	}
	it.SeekGE(base.SearchKey([]byte("zzz"), base.MaxSeq))
	if it.Valid() {
		t.Fatal("SeekGE past the end is valid")
	}
}

func TestOutOfOrderAddFails(t *testing.T) {
	fs := vfs.NewFaultFS()
	f, _ := fs.Create("t.sst")
	w := NewWriter(f, WriterOptions{})
	w.Add(base.MakeKey([]byte("b"), 1, base.KindPut), nil)
	if err := w.Add(base.MakeKey([]byte("a"), 1, base.KindPut), nil); err == nil {
		t.Fatal("accepted a key out of order")
	}
}

// TestCorruptBlockIsDetected flips one byte in every data block in turn and
// checks that reading through the table reports corruption.
func TestCorruptBlockIsDetected(t *testing.T) {
	fs := vfs.NewFaultFS()
	writeTable(t, fs, entries(500), WriterOptions{BloomBitsPerKey: 10})
	good, _ := fs.ReadFile("t.sst")
	r := open(t, fs)
	for b, ie := range r.index {
		for _, at := range []uint64{ie.h.off, ie.h.off + ie.h.size/2, ie.h.off + ie.h.size - 1} {
			bad := append([]byte{}, good...)
			bad[at] ^= 0x10
			fs.WriteFile("t.sst", bad)
			r := open(t, fs)
			it := r.NewIterator()
			for it.First(); it.Valid(); it.Next() {
			}
			if !errors.Is(it.Err(), base.ErrCorrupt) {
				t.Fatalf("block %d byte %d: scan error = %v", b, at, it.Err())
			}
			it = r.NewIterator()
			it.SeekGE(ie.first)
			if !errors.Is(it.Err(), base.ErrCorrupt) {
				t.Fatalf("block %d byte %d: seek error = %v", b, at, it.Err())
			}
		}
	}
}

// TestCorruptMetadataFailsOpen corrupts every byte of the index, filter and
// footer and checks that Open refuses the table.
func TestCorruptMetadataFailsOpen(t *testing.T) {
	fs := vfs.NewFaultFS()
	writeTable(t, fs, entries(200), WriterOptions{BloomBitsPerKey: 10})
	good, _ := fs.ReadFile("t.sst")
	r := open(t, fs)
	last := r.index[len(r.index)-1].h
	for at := last.off + last.size; at < uint64(len(good)); at++ {
		bad := append([]byte{}, good...)
		bad[at] ^= 0x01
		fs.WriteFile("t.sst", bad)
		f, _ := fs.Open("t.sst")
		if _, err := Open(f, "t.sst"); !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("byte %d: Open error = %v", at, err)
		}
	}
	for _, n := range []int{0, 10, footerLen - 1} {
		fs.WriteFile("t.sst", good[:n])
		f, _ := fs.Open("t.sst")
		if _, err := Open(f, "t.sst"); !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("%d-byte file: Open error = %v", n, err)
		}
	}
}

func TestEmptyFilterMatchesEverything(t *testing.T) {
	fs := vfs.NewFaultFS()
	writeTable(t, fs, entries(10), WriterOptions{BloomBitsPerKey: 0})
	if !open(t, fs).MayContain([]byte("absent")) {
		t.Fatal("table without a filter excluded a key")
	}
}
