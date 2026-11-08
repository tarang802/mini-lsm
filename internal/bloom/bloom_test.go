package bloom

import (
	"fmt"
	"math"
	"testing"
)

func build(n, bitsPerKey int) []byte {
	hashes := make([]uint64, n)
	for i := range hashes {
		hashes[i] = Hash([]byte(fmt.Sprintf("present-%d", i)))
	}
	return Build(hashes, bitsPerKey)
}

// TestNoFalseNegatives checks every added key across a range of filter sizes.
func TestNoFalseNegatives(t *testing.T) {
	for _, n := range []int{0, 1, 7, 100, 10000} {
		for _, bpk := range []int{1, 4, 10, 20} {
			f := build(n, bpk)
			for i := 0; i < n; i++ {
				if !MayContain(f, []byte(fmt.Sprintf("present-%d", i))) {
					t.Fatalf("n=%d bpk=%d: false negative for key %d", n, bpk, i)
				}
			}
		}
	}
}

func TestFalsePositiveRateNearTheory(t *testing.T) {
	const n = 20000
	for _, bpk := range []int{4, 8, 10, 14} {
		f := build(n, bpk)
		fp := 0
		for i := 0; i < n; i++ {
			if MayContain(f, []byte(fmt.Sprintf("absent-%d", i))) {
				fp++
			}
		}
		got, want := float64(fp)/n, TheoreticalFPR(bpk)
		if math.Abs(got-want) > want*0.5+0.002 {
			t.Errorf("bpk=%d: measured FPR %.4f, theory %.4f", bpk, got, want)
		}
	}
}

func TestDegenerateFilters(t *testing.T) {
	if Build([]uint64{1, 2}, 0) != nil {
		t.Fatal("bitsPerKey 0 should disable the filter")
	}
	if !MayContain(nil, []byte("x")) || !MayContain([]byte{0, 0, 0, 99}, []byte("x")) {
		t.Fatal("missing or unknown filters must match every key")
	}
	if MayContain(build(0, 10), []byte("x")) {
		t.Fatal("empty filter matched a key")
	}
}
