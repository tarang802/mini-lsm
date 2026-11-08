package iter

import (
	"errors"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
)

func slice(entries ...string) *Slice {
	s := &Slice{}
	for i, e := range entries {
		s.Keys = append(s.Keys, base.MakeKey([]byte(e), uint64(100-i), base.KindPut))
		s.Values = append(s.Values, []byte(e))
	}
	return s
}

func collect(m *Merging) []string {
	var out []string
	for ; m.Valid(); m.Next() {
		out = append(out, string(base.UserKey(m.Key())))
	}
	return out
}

func TestMergingInterleaves(t *testing.T) {
	m := NewMerging(slice("a", "d", "g"), slice("b", "e"), slice(), slice("c", "f", "h"))
	m.First()
	got := collect(m)
	want := "abcdefgh"
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range got {
		if got[i] != string(want[i]) {
			t.Fatalf("got %v", got)
		}
	}
	m.SeekGE(base.MakeKey([]byte("e"), base.MaxSeq, base.KindPut))
	if got := collect(m); len(got) != 4 || got[0] != "e" {
		t.Fatalf("after seek: %v", got)
	}
}

type failing struct{ Slice }

var errBoom = errors.New("boom")

func (f *failing) Valid() bool { return false }
func (f *failing) Err() error  { return errBoom }

func TestMergingSurfacesChildErrors(t *testing.T) {
	m := NewMerging(slice("a"), &failing{})
	m.First()
	if m.Valid() || !errors.Is(m.Err(), errBoom) {
		t.Fatalf("valid=%v err=%v", m.Valid(), m.Err())
	}
}
