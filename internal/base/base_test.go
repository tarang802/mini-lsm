package base

import (
	"sort"
	"testing"
)

func TestKeyOrder(t *testing.T) {
	keys := [][]byte{
		MakeKey([]byte("b"), 1, KindPut),
		MakeKey([]byte("a"), 1, KindPut),
		MakeKey([]byte("a"), 9, KindDelete),
		MakeKey([]byte("a"), 5, KindPut),
		MakeKey([]byte("ab"), 2, KindPut),
	}
	sort.Slice(keys, func(i, j int) bool { return Compare(keys[i], keys[j]) < 0 })
	want := []struct {
		ukey string
		seq  uint64
	}{{"a", 9}, {"a", 5}, {"a", 1}, {"ab", 2}, {"b", 1}}
	for i, w := range want {
		ukey, seq, _, ok := ParseKey(keys[i])
		if !ok || string(ukey) != w.ukey || seq != w.seq {
			t.Fatalf("position %d: got %q@%d, want %q@%d", i, ukey, seq, w.ukey, w.seq)
		}
	}
}

func TestSearchKeySkipsNewerEntries(t *testing.T) {
	newer := MakeKey([]byte("k"), 10, KindPut)
	older := MakeKey([]byte("k"), 4, KindDelete)
	s := SearchKey([]byte("k"), 7)
	if Compare(newer, s) >= 0 || Compare(older, s) < 0 {
		t.Fatal("search key does not separate newer from older entries")
	}
	if Compare(SearchKey([]byte("k"), 4), older) > 0 {
		t.Fatal("search key at seq 4 sorts after the seq 4 entry")
	}
}

func TestParseKeyRejectsBadInput(t *testing.T) {
	if _, _, _, ok := ParseKey([]byte("short")); ok {
		t.Fatal("accepted a key without a trailer")
	}
	bad := MakeKey([]byte("k"), 1, KindPut)
	bad[len(bad)-TrailerLen] = 7
	if _, _, _, ok := ParseKey(bad); ok {
		t.Fatal("accepted an unknown kind")
	}
}
