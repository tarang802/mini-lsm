package memtable

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
)

func TestGetHonoursSequenceNumbers(t *testing.T) {
	m := New()
	m.Add(1, base.KindPut, []byte("k"), []byte("v1"))
	m.Add(5, base.KindPut, []byte("k"), []byte("v5"))
	m.Add(9, base.KindDelete, []byte("k"), nil)
	cases := []struct {
		seq   uint64
		value string
		kind  base.Kind
		found bool
	}{
		{0, "", 0, false},
		{1, "v1", base.KindPut, true},
		{4, "v1", base.KindPut, true},
		{5, "v5", base.KindPut, true},
		{9, "", base.KindDelete, true},
		{base.MaxSeq, "", base.KindDelete, true},
	}
	for _, c := range cases {
		v, kind, found := m.Get([]byte("k"), c.seq)
		if found != c.found || (found && (kind != c.kind || string(v) != c.value)) {
			t.Errorf("seq %d: got %q kind=%d found=%v", c.seq, v, kind, found)
		}
	}
	if _, _, found := m.Get([]byte("j"), base.MaxSeq); found {
		t.Error("found a missing key")
	}
}

func TestIteratorOrder(t *testing.T) {
	m := New()
	rnd := rand.New(rand.NewPCG(1, 2))
	var want [][]byte
	for i := 0; i < 2000; i++ {
		k := []byte(fmt.Sprintf("key-%04d", rnd.IntN(500)))
		seq := uint64(i + 1)
		m.Add(seq, base.KindPut, k, k)
		want = append(want, base.MakeKey(k, seq, base.KindPut))
	}
	sort.Slice(want, func(i, j int) bool { return base.Compare(want[i], want[j]) < 0 })
	it := m.NewIterator()
	i := 0
	for it.First(); it.Valid(); it.Next() {
		if base.Compare(it.Key(), want[i]) != 0 {
			t.Fatalf("entry %d out of order", i)
		}
		i++
	}
	if i != len(want) {
		t.Fatalf("iterated %d entries, want %d", i, len(want))
	}
	it.SeekGE(base.SearchKey([]byte("key-0250"), base.MaxSeq))
	if !it.Valid() || string(base.UserKey(it.Key())) < "key-0250" {
		t.Fatal("SeekGE landed before its target")
	}
}

func TestConcurrentReadersDuringWrites(t *testing.T) {
	m := New()
	const n = 5000
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var prev []byte
				it := m.NewIterator()
				for it.First(); it.Valid(); it.Next() {
					if prev != nil && base.Compare(prev, it.Key()) >= 0 {
						t.Error("reader saw keys out of order")
						return
					}
					prev = it.Key()
				}
			}
		}()
	}
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("%08d", (i*7919)%n))
		m.Add(uint64(i+1), base.KindPut, k, k)
	}
	close(stop)
	wg.Wait()
	if m.Empty() || m.ApproximateSize() <= 0 {
		t.Fatal("memtable reports no data")
	}
}
