package manifest

import (
	"errors"
	"reflect"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

func sampleEdit() *Edit {
	e := &Edit{}
	e.SetLogNumber(7)
	e.SetNextFile(12)
	e.SetLastSeq(4096)
	e.Deleted = []DeletedFile{{Level: 0, Num: 3}, {Level: 1, Num: 5}}
	e.Added = []FileEntry{{
		Level: 1, Num: 11, Size: 8192,
		Smallest: base.MakeKey([]byte("a"), 9, base.KindPut), Largest: base.MakeKey([]byte("m"), 2, base.KindDelete),
		SmallestSeq: 2, LargestSeq: 9,
	}}
	return e
}

func TestEditRoundTrip(t *testing.T) {
	e := sampleEdit()
	got, err := DecodeEdit(e.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, e) {
		t.Fatalf("got %+v\nwant %+v", got, e)
	}
}

func writeEdits(t testing.TB, n int) []byte {
	fs := vfs.NewFaultFS()
	f, _ := fs.Create("MANIFEST")
	w := NewWriter(f)
	for i := 0; i < n; i++ {
		if _, err := w.Append(sampleEdit()); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := fs.ReadFile("MANIFEST")
	return data
}

func TestIncompleteTailIsIgnored(t *testing.T) {
	data := writeEdits(t, 3)
	recLen := len(data) / 3
	for cut := 2 * recLen; cut < len(data); cut++ {
		edits, err := ReadEdits(data[:cut])
		if err != nil || len(edits) != 2 {
			t.Fatalf("cut at %d: %d edits, err %v", cut, len(edits), err)
		}
	}
}

func TestChecksumMismatchIsCorruption(t *testing.T) {
	data := writeEdits(t, 2)
	data[len(data)-1] ^= 1
	if _, err := ReadEdits(data); !errors.Is(err, base.ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func TestDecodeRejectsMalformedEdits(t *testing.T) {
	bad := [][]byte{
		{99},                       // unknown tag
		{tagAdded, 1},              // truncated
		{tagDeleted, MaxLevels, 1}, // level out of range
		{tagAdded, 0, 1, 1, 0, 0, 2, 'a', 'b', 2, 'a', 'b'}, // key without a trailer
	}
	for i, b := range bad {
		if _, err := DecodeEdit(b); !errors.Is(err, base.ErrCorrupt) {
			t.Errorf("case %d: err = %v", i, err)
		}
	}
}
