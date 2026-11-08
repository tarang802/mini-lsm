package wal

import (
	"bytes"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
)

func FuzzDecode(f *testing.F) {
	f.Add(Append(nil, Record{Kind: base.KindPut, Seq: 7, Key: []byte("key"), Value: []byte("value")}))
	f.Add(Append(nil, Record{Kind: base.KindDelete, Seq: 1, Key: []byte("k")}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		r, n, ok := Decode(data)
		if !ok {
			return
		}
		if n > len(data) || n < HeaderLen {
			t.Fatalf("n = %d for %d bytes", n, len(data))
		}
		again := Append(nil, r)
		if !bytes.Equal(again, data[:n]) {
			t.Fatal("re-encoding a decoded record changed it")
		}
	})
}
