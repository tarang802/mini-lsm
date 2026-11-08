package sstable

import (
	"errors"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

// FuzzOpenAndScan feeds arbitrary bytes to the table reader. It must either
// reject the input as corrupt or read it without panicking.
func FuzzOpenAndScan(f *testing.F) {
	fs := vfs.NewFaultFS()
	file, _ := fs.Create("seed")
	w := NewWriter(file, WriterOptions{BlockSize: 64, BloomBitsPerKey: 10})
	for _, e := range entries(20) {
		w.Add(e.key, e.value)
	}
	w.Finish()
	seed, _ := fs.ReadFile("seed")
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		fs := vfs.NewFaultFS()
		fs.WriteFile("t.sst", data)
		file, _ := fs.Open("t.sst")
		r, err := Open(file, "t.sst")
		if err != nil {
			if !errors.Is(err, base.ErrCorrupt) {
				t.Fatalf("non-corruption error: %v", err)
			}
			return
		}
		it := r.NewIterator()
		for it.First(); it.Valid(); it.Next() {
		}
		if err := it.Err(); err != nil && !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("non-corruption error: %v", err)
		}
	})
}

// FuzzDecodeEntry checks the block entry decoder on arbitrary input.
func FuzzDecodeEntry(f *testing.F) {
	f.Add(appendEntry(nil, []byte("key"), []byte("value")))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		k, v, n, ok := decodeEntry(data)
		if !ok {
			return
		}
		if n > len(data) || len(k)+len(v) > n {
			t.Fatalf("decoded past the input: n=%d len=%d", n, len(data))
		}
	})
}
