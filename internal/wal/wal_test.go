package wal

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/vfs"
)

func sampleRecords() []Record {
	var recs []Record
	for i := 0; i < 6; i++ {
		r := Record{Kind: base.KindPut, Seq: uint64(i + 1), Key: []byte(fmt.Sprintf("key-%d", i)), Value: bytes.Repeat([]byte{byte('a' + i)}, i*3)}
		if i == 3 {
			r.Kind, r.Value = base.KindDelete, nil
		}
		recs = append(recs, r)
	}
	return recs
}

// encode returns the log bytes for recs and the offset where each record ends.
func encode(recs []Record) ([]byte, []int) {
	var buf []byte
	var ends []int
	for _, r := range recs {
		buf = Append(buf, r)
		ends = append(ends, len(buf))
	}
	return buf, ends
}

func replay(t *testing.T, fs *vfs.FaultFS) ([]Record, bool) {
	t.Helper()
	var got []Record
	truncated, err := Replay(fs, "log", func(r Record) error {
		got = append(got, Record{r.Kind, r.Seq, append([]byte{}, r.Key...), append([]byte{}, r.Value...)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, truncated
}

func sameRecords(a, b []Record) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Kind != b[i].Kind || a[i].Seq != b[i].Seq || !bytes.Equal(a[i].Key, b[i].Key) || !bytes.Equal(a[i].Value, b[i].Value) {
			return false
		}
	}
	return true
}

func TestRoundTrip(t *testing.T) {
	fs := vfs.NewFaultFS()
	f, _ := fs.Create("log")
	w := NewWriter(f)
	recs := sampleRecords()
	if _, err := w.Add(recs[:2]); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add(recs[2:]); err != nil {
		t.Fatal(err)
	}
	got, truncated := replay(t, fs)
	if truncated || !sameRecords(got, recs) {
		t.Fatalf("got %v truncated=%v", got, truncated)
	}
}

// TestTornTailAtEveryOffset cuts the log at every byte offset and checks that
// replay recovers exactly the records that end at or before the cut, and that
// the file is truncated to the end of the last of them.
func TestTornTailAtEveryOffset(t *testing.T) {
	recs := sampleRecords()
	full, ends := encode(recs)
	for cut := 0; cut <= len(full); cut++ {
		fs := vfs.NewFaultFS()
		fs.WriteFile("log", full[:cut])
		complete := 0
		for complete < len(ends) && ends[complete] <= cut {
			complete++
		}
		got, truncated := replay(t, fs)
		if !sameRecords(got, recs[:complete]) {
			t.Fatalf("cut at %d: recovered %d records, want %d", cut, len(got), complete)
		}
		goodLen := 0
		if complete > 0 {
			goodLen = ends[complete-1]
		}
		if truncated != (goodLen != cut) {
			t.Fatalf("cut at %d: truncated=%v", cut, truncated)
		}
		after, _ := fs.ReadFile("log")
		if len(after) != goodLen {
			t.Fatalf("cut at %d: file is %d bytes after replay, want %d", cut, len(after), goodLen)
		}
	}
}

// TestCorruptLastRecordAtEveryByte flips each byte of the final record and
// checks that every earlier record is recovered and nothing after.
func TestCorruptLastRecordAtEveryByte(t *testing.T) {
	recs := sampleRecords()
	full, ends := encode(recs)
	lastStart := ends[len(ends)-2]
	for i := lastStart; i < len(full); i++ {
		bad := append([]byte{}, full...)
		bad[i] ^= 0x41
		fs := vfs.NewFaultFS()
		fs.WriteFile("log", bad)
		got, truncated := replay(t, fs)
		if !truncated || !sameRecords(got, recs[:len(recs)-1]) {
			t.Fatalf("flip at %d: recovered %d records, truncated=%v", i, len(got), truncated)
		}
	}
}

func TestReplayStopsAtFirstBadRecord(t *testing.T) {
	recs := sampleRecords()
	full, ends := encode(recs)
	full[ends[1]+2] ^= 0xff // inside the third record's checksum
	fs := vfs.NewFaultFS()
	fs.WriteFile("log", full)
	got, _ := replay(t, fs)
	if !sameRecords(got, recs[:2]) {
		t.Fatalf("recovered %d records past a corrupt one", len(got))
	}
}

func TestDecodeRejectsUnknownKind(t *testing.T) {
	rec := Append(nil, Record{Kind: base.KindPut, Seq: 1, Key: []byte("k")})
	rec[8] = 9
	if _, _, ok := Decode(rec); ok {
		t.Fatal("decoded a record with an unknown kind")
	}
}
