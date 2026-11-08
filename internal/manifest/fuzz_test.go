package manifest

import (
	"errors"
	"testing"

	"github.com/tarang802/mini-lsm/internal/base"
)

func FuzzReadEdits(f *testing.F) {
	f.Add(writeEdits(f, 2))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		edits, err := ReadEdits(data)
		if err != nil {
			if !errors.Is(err, base.ErrCorrupt) {
				t.Fatalf("non-corruption error: %v", err)
			}
			return
		}
		for _, e := range edits {
			if _, err := DecodeEdit(e.Encode()); err != nil {
				t.Fatalf("re-encoded edit does not decode: %v", err)
			}
		}
	})
}
