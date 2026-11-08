package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"

	"github.com/tarang802/mini-lsm/vfs"
)

// smallOptions makes every mechanism kick in after a few kilobytes.
func smallOptions(fs vfs.FS, policy CompactionPolicy) *Options {
	return &Options{
		FS:                  fs,
		MemtableSize:        2 << 10,
		BlockSize:           256,
		Compaction:          policy,
		L0CompactionTrigger: 3,
		LevelBaseBytes:      8 << 10,
		LevelMultiplier:     4,
		TargetFileSize:      4 << 10,
		TieredMinMerge:      3,
		MaxManifestSize:     8 << 10,
		inline:              true,
	}
}

var policies = []CompactionPolicy{Leveled, SizeTiered}

func mustOpen(t testing.TB, opts *Options) *DB {
	t.Helper()
	db, err := Open("db", opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func get(t testing.TB, db interface{ Get([]byte) ([]byte, error) }, key string) (string, bool) {
	t.Helper()
	v, err := db.Get([]byte(key))
	if errors.Is(err, ErrNotFound) {
		return "", false
	}
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	return string(v), true
}

// scan returns the database contents as seen by it.
func scan(t testing.TB, it *Iterator) map[string]string {
	t.Helper()
	defer it.Close()
	out := map[string]string{}
	var prev []byte
	for it.First(); it.Valid(); it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("iterator went backwards: %q then %q", prev, it.Key())
		}
		prev = append(prev[:0], it.Key()...)
		out[string(it.Key())] = string(it.Value())
	}
	if err := it.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	return out
}

func sameMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func diff(want, got map[string]string) string {
	var lines []string
	for k, v := range want {
		if w, ok := got[k]; !ok {
			lines = append(lines, fmt.Sprintf("missing %q", k))
		} else if w != v {
			lines = append(lines, fmt.Sprintf("%q = %q, want %q", k, w, v))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			lines = append(lines, fmt.Sprintf("unexpected %q", k))
		}
	}
	sort.Strings(lines)
	if len(lines) > 10 {
		lines = append(lines[:10], fmt.Sprintf("... and %d more", len(lines)-10))
	}
	return fmt.Sprint(lines)
}

func TestPutGetDelete(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			fs := vfs.NewFaultFS()
			db := mustOpen(t, smallOptions(fs, p))
			defer db.Close()
			db.Put([]byte("a"), []byte("1"))
			db.Put([]byte("b"), []byte("2"))
			db.Put([]byte("a"), []byte("3"))
			db.Delete([]byte("b"))
			if v, ok := get(t, db, "a"); !ok || v != "3" {
				t.Fatalf("a = %q, %v", v, ok)
			}
			if _, ok := get(t, db, "b"); ok {
				t.Fatal("deleted key is visible")
			}
			if _, ok := get(t, db, "c"); ok {
				t.Fatal("missing key is visible")
			}
		})
	}
}

func TestReopenRecoversFromLogAndTables(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			fs := vfs.NewFaultFS()
			want := map[string]string{}
			db := mustOpen(t, smallOptions(fs, p))
			for i := 0; i < 600; i++ {
				k, v := fmt.Sprintf("k%04d", i%250), fmt.Sprintf("v%d", i)
				if err := db.Put([]byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
				want[k] = v
			}
			if s := db.Stats(); s.Flushes == 0 || s.Compactions == 0 {
				t.Fatalf("workload too small: %+v", s)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = mustOpen(t, smallOptions(fs, p))
			defer db.Close()
			if got := scan(t, db.NewIterator(nil, nil)); !sameMap(got, want) {
				t.Fatalf("after reopen: %s", diff(want, got))
			}
		})
	}
}

func TestConcurrentWritersAndReaders(t *testing.T) {
	for _, sp := range []SyncPolicy{SyncAlways, SyncBatch, SyncNone} {
		t.Run(sp.String(), func(t *testing.T) {
			opts := smallOptions(vfs.NewFaultFS(), Leveled)
			opts.inline, opts.SyncPolicy = false, sp
			db := mustOpen(t, opts)
			const writers, perWriter = 8, 300
			errs := make(chan error, writers)
			for w := 0; w < writers; w++ {
				go func() {
					for i := 0; i < perWriter; i++ {
						k := fmt.Sprintf("w%d-%04d", w, i)
						if err := db.Put([]byte(k), []byte(k)); err != nil {
							errs <- err
							return
						}
						if i%50 == 0 {
							db.NewIterator(nil, nil).Close()
						}
					}
					errs <- nil
				}()
			}
			for w := 0; w < writers; w++ {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Compact(); err != nil {
				t.Fatal(err)
			}
			got := scan(t, db.NewIterator(nil, nil))
			if len(got) != writers*perWriter {
				t.Fatalf("%d keys, want %d", len(got), writers*perWriter)
			}
			if s := db.Stats(); s.WriteGroups >= writers*perWriter && sp != SyncNone {
				t.Logf("no write grouping happened (%d groups)", s.WriteGroups)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestIteratorBounds(t *testing.T) {
	db := mustOpen(t, smallOptions(vfs.NewFaultFS(), Leveled))
	defer db.Close()
	for i := 0; i < 100; i++ {
		db.Put([]byte(fmt.Sprintf("%03d", i)), []byte("v"))
	}
	got := scan(t, db.NewIterator([]byte("010"), []byte("020")))
	if len(got) != 10 {
		t.Fatalf("got %d keys in [010, 020)", len(got))
	}
	it := db.NewIterator([]byte("010"), nil)
	defer it.Close()
	it.Seek([]byte("005"))
	if !it.Valid() || string(it.Key()) != "010" {
		t.Fatalf("seek below the lower bound landed on %q", it.Key())
	}
	it.Seek([]byte("0505"))
	if !it.Valid() || string(it.Key()) != "051" {
		t.Fatalf("seek landed on %q", it.Key())
	}
}

// TestBloomFiltersSkipTables checks that lookups of missing keys are mostly
// answered by filters, and that filters never hide a present key.
func TestBloomFiltersSkipTables(t *testing.T) {
	db := mustOpen(t, smallOptions(vfs.NewFaultFS(), SizeTiered))
	defer db.Close()
	for i := 0; i < 2000; i++ {
		db.Put([]byte(fmt.Sprintf("key-%05d", i*2)), []byte("v"))
	}
	db.Flush()
	before := db.Stats()
	for i := 0; i < 2000; i++ {
		if _, ok := get(t, db, fmt.Sprintf("key-%05d", i*2)); !ok {
			t.Fatalf("present key %d not found", i*2)
		}
		if _, ok := get(t, db, fmt.Sprintf("key-%05d", i*2+1)); ok {
			t.Fatalf("absent key %d found", i*2+1)
		}
	}
	s := db.Stats()
	probes, skips := s.FilesProbed-before.FilesProbed, s.BloomSkips-before.BloomSkips
	if probes == 0 || float64(skips)/float64(probes) < 0.3 {
		t.Fatalf("filters skipped %d of %d probes", skips, probes)
	}
}

func TestCorruptTableIsReportedByGet(t *testing.T) {
	fs := vfs.NewFaultFS()
	db := mustOpen(t, smallOptions(fs, Leveled))
	for i := 0; i < 50; i++ {
		db.Put([]byte(fmt.Sprintf("k%02d", i)), bytes.Repeat([]byte("v"), 20))
	}
	db.Flush()
	db.Close()
	names, _ := fs.List("db")
	for _, n := range names {
		if typ, _ := parseName(n); typ == typeTable {
			data, _ := fs.ReadFile("db/" + n)
			data[10] ^= 0xff // inside the first data block
			fs.WriteFile("db/"+n, data)
		}
	}
	db = mustOpen(t, smallOptions(fs, Leveled))
	defer db.Close()
	if _, err := db.Get([]byte("k00")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Get on a corrupt block: %v", err)
	}
	it := db.NewIterator(nil, nil)
	for it.First(); it.Valid(); it.Next() {
	}
	if !errors.Is(it.Close(), ErrCorrupt) {
		t.Fatalf("scan over a corrupt block: %v", it.Err())
	}
}

// TestCompactionPreservesContents runs a random workload and checks that
// neither automatic nor manual compaction changes what a scan returns.
func TestCompactionPreservesContents(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			db := mustOpen(t, smallOptions(vfs.NewFaultFS(), p))
			defer db.Close()
			rnd := rand.New(rand.NewPCG(7, 11))
			want := map[string]string{}
			for i := 0; i < 5000; i++ {
				k := fmt.Sprintf("k%04d", rnd.IntN(800))
				if rnd.IntN(4) == 0 {
					db.Delete([]byte(k))
					delete(want, k)
				} else {
					v := fmt.Sprintf("v%d", i)
					db.Put([]byte(k), []byte(v))
					want[k] = v
				}
				if i%1000 == 999 {
					if got := scan(t, db.NewIterator(nil, nil)); !sameMap(got, want) {
						t.Fatalf("after %d ops: %s", i+1, diff(want, got))
					}
				}
			}
			before := scan(t, db.NewIterator(nil, nil))
			if err := db.Compact(); err != nil {
				t.Fatal(err)
			}
			after := scan(t, db.NewIterator(nil, nil))
			if !sameMap(before, after) || !sameMap(after, want) {
				t.Fatalf("manual compaction changed contents: %s", diff(want, after))
			}
			if s := db.Stats(); s.TombstonesDropped == 0 || s.VersionsDropped == 0 {
				t.Fatalf("compaction dropped nothing: %+v", s)
			}
		})
	}
}

// TestDeletedKeysNeverReappear deletes keys whose older values sit at
// several depths, compacts in stages, reopens, and checks the keys stay gone.
func TestDeletedKeysNeverReappear(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			fs := vfs.NewFaultFS()
			db := mustOpen(t, smallOptions(fs, p))
			key := func(i int) []byte { return []byte(fmt.Sprintf("key-%04d", i)) }
			// Old values, pushed to the bottom.
			for i := 0; i < 400; i++ {
				db.Put(key(i), bytes.Repeat([]byte("old"), 10))
			}
			db.Compact()
			// Newer values for half the keys, left higher up.
			for i := 0; i < 400; i += 2 {
				db.Put(key(i), []byte("new"))
			}
			db.Flush()
			deleted := map[int]bool{}
			for i := 0; i < 400; i += 3 {
				db.Delete(key(i))
				deleted[i] = true
			}
			check := func(stage string) {
				t.Helper()
				for i := 0; i < 400; i++ {
					_, ok := get(t, db, string(key(i)))
					if deleted[i] && ok {
						t.Fatalf("%s: deleted key %d reappeared", stage, i)
					}
					if !deleted[i] && !ok {
						t.Fatalf("%s: key %d lost", stage, i)
					}
				}
				if n := len(scan(t, db.NewIterator([]byte("key-"), []byte("key.")))); n != 400-len(deleted) {
					t.Fatalf("%s: scan returned %d keys", stage, n)
				}
			}
			check("memtable")
			db.Flush()
			check("flushed")
			// Pad with unrelated writes so automatic compaction moves the
			// tombstones down level by level.
			for i := 0; i < 3000; i++ {
				db.Put([]byte(fmt.Sprintf("pad-%05d", i)), bytes.Repeat([]byte("p"), 30))
			}
			check("partially compacted")
			db.Close()
			db = mustOpen(t, smallOptions(fs, p))
			check("reopened")
			snap := db.Snapshot()
			db.Compact()
			check("fully compacted with a snapshot held")
			snap.Release()
			db.Compact()
			check("fully compacted")
			db.Close()
		})
	}
}

// TestIteratorSeesConsistentSnapshot rewrites and deletes every key, flushes
// and compacts, and checks that an iterator and a snapshot opened earlier
// still see the old contents.
func TestIteratorSeesConsistentSnapshot(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			db := mustOpen(t, smallOptions(vfs.NewFaultFS(), p))
			defer db.Close()
			want := map[string]string{}
			for i := 0; i < 300; i++ {
				k, v := fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i)
				db.Put([]byte(k), []byte(v))
				want[k] = v
			}
			db.Flush()
			it := db.NewIterator(nil, nil)
			snap := db.Snapshot()
			defer snap.Release()
			for i := 0; i < 300; i++ {
				k := fmt.Sprintf("k%03d", i)
				if i%2 == 0 {
					db.Delete([]byte(k))
				} else {
					db.Put([]byte(k), []byte("changed"))
				}
			}
			db.Put([]byte("new-key"), []byte("x"))
			db.Compact()
			if got := scan(t, it); !sameMap(got, want) {
				t.Fatalf("iterator: %s", diff(want, got))
			}
			if got := scan(t, snap.NewIterator(nil, nil)); !sameMap(got, want) {
				t.Fatalf("snapshot iterator: %s", diff(want, got))
			}
			for k, v := range want {
				if got, ok := get(t, snap, k); !ok || got != v {
					t.Fatalf("snapshot get %q = %q, %v", k, got, ok)
				}
			}
			if _, ok := get(t, db, "k000"); ok {
				t.Fatal("current view sees a deleted key")
			}
		})
	}
}

func TestOpenRemovesUnreferencedFiles(t *testing.T) {
	fs := vfs.NewFaultFS()
	db := mustOpen(t, smallOptions(fs, Leveled))
	for i := 0; i < 500; i++ {
		db.Put([]byte(fmt.Sprintf("k%04d", i)), []byte("v"))
	}
	db.Close()
	fs.WriteFile("db/999990.sst", []byte("orphan"))
	fs.WriteFile("db/999991.dbtmp", []byte("tmp"))
	fs.WriteFile("db/000001.log", []byte("stale log"))
	db = mustOpen(t, smallOptions(fs, Leveled))
	defer db.Close()
	names, _ := fs.List("db")
	for _, n := range []string{"999990.sst", "999991.dbtmp", "000001.log"} {
		if slices.Contains(names, n) {
			t.Fatalf("%s survived open: %v", n, names)
		}
	}
	if got := len(scan(t, db.NewIterator(nil, nil))); got != 500 {
		t.Fatalf("%d keys after cleanup", got)
	}
}

func TestClosedDatabaseRejectsCalls(t *testing.T) {
	db := mustOpen(t, smallOptions(vfs.NewFaultFS(), Leveled))
	db.Close()
	if err := db.Put([]byte("k"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put: %v", err)
	}
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get: %v", err)
	}
	if err := db.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Close: %v", err)
	}
}
