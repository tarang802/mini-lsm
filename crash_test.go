package lsm

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/tarang802/mini-lsm/vfs"
)

type mutation struct {
	key, value string
	del        bool
}

func (m mutation) applyTo(state map[string]string) map[string]string {
	next := maps.Clone(state)
	if m.del {
		delete(next, m.key)
	} else {
		next[m.key] = m.value
	}
	return next
}

// crashOutcome records what a workload got acknowledged before it failed.
type crashOutcome struct {
	history  []map[string]string // state after each acknowledged write, starting empty
	inflight *mutation           // the write whose call failed, if any
}

func (o *crashOutcome) acked() map[string]string { return o.history[len(o.history)-1] }

// crashWorkload opens a database and runs a fixed sequence of puts, deletes,
// flushes and compactions until it finishes or a call fails. Small sizes
// make it flush, compact and roll the manifest many times.
func crashWorkload(fs vfs.FS, opts Options) *crashOutcome {
	out := &crashOutcome{history: []map[string]string{{}}}
	opts.FS = fs
	db, err := Open("db", &opts)
	if err != nil {
		return out
	}
	defer db.Close()
	rnd := rand.New(rand.NewPCG(42, uint64(opts.Compaction)))
	for i := 0; i < 220; i++ {
		m := mutation{key: fmt.Sprintf("k%02d", rnd.IntN(40))}
		var err error
		switch r := rnd.IntN(20); {
		case r < 14:
			m.value = fmt.Sprintf("v%03d-%s", i, strings.Repeat("x", rnd.IntN(80)))
			err = db.Put([]byte(m.key), []byte(m.value))
		case r < 18:
			m.del = true
			err = db.Delete([]byte(m.key))
		case r < 19:
			if err = db.Flush(); err != nil {
				return out
			}
			continue
		default:
			if err = db.Compact(); err != nil {
				return out
			}
			continue
		}
		if err != nil {
			out.inflight = &m
			return out
		}
		out.history = append(out.history, m.applyTo(out.acked()))
	}
	return out
}

func crashOptions(policy CompactionPolicy, sync SyncPolicy) Options {
	o := *smallOptions(nil, policy)
	o.MemtableSize = 1 << 10
	o.MaxManifestSize = 2 << 10
	o.SyncPolicy = sync
	return o
}

// recoveredState reopens the rebooted filesystem and returns its contents.
func recoveredState(t *testing.T, fs vfs.FS, opts Options) map[string]string {
	t.Helper()
	opts.FS = fs
	db, err := Open("db", &opts)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer db.Close()
	return scan(t, db.NewIterator(nil, nil))
}

// TestCrashAtEveryWriteAndSync runs the workload once per write and sync
// call, crashing at that call, then reboots and checks the recovered state.
// Under SyncAlways no acknowledged write may be lost: the database must hold
// exactly the acknowledged writes, plus possibly the one in flight. Every
// crash point covers a log append, a table write, a manifest append, the
// CURRENT swap or a directory sync.
func TestCrashAtEveryWriteAndSync(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			opts := crashOptions(p, SyncAlways)
			clean := vfs.NewFaultFS()
			crashWorkload(clean, opts)
			total := clean.Ops()
			step := 1
			if testing.Short() {
				step = 7
			}
			for n := 1; n <= total; n += step {
				for _, keep := range []bool{false, true} {
					fs := vfs.NewFaultFS()
					fs.CrashAt(n, (n*7)%23)
					out := crashWorkload(fs, opts)
					got := recoveredState(t, fs.Reboot(keep), opts)
					want := out.acked()
					if sameMap(got, want) {
						continue
					}
					if out.inflight != nil && sameMap(got, out.inflight.applyTo(want)) {
						continue
					}
					t.Fatalf("crash at call %d of %d (keepUnsynced=%v): %s", n, total, keep, diff(want, got))
				}
			}
			t.Logf("checked %d crash points", total)
		})
	}
}

// TestCrashWithSyncNoneRecoversAPrefix checks the weaker SyncNone guarantee:
// after a crash the database holds the state as of some prefix of the
// acknowledged writes, never a mix.
func TestCrashWithSyncNoneRecoversAPrefix(t *testing.T) {
	opts := crashOptions(Leveled, SyncNone)
	clean := vfs.NewFaultFS()
	crashWorkload(clean, opts)
	total := clean.Ops()
	for n := 1; n <= total; n++ {
		for _, keep := range []bool{false, true} {
			fs := vfs.NewFaultFS()
			fs.CrashAt(n, (n*5)%19)
			out := crashWorkload(fs, opts)
			got := recoveredState(t, fs.Reboot(keep), opts)
			candidates := out.history
			if out.inflight != nil {
				candidates = append(candidates, out.inflight.applyTo(out.acked()))
			}
			ok := false
			for _, c := range candidates {
				if sameMap(got, c) {
					ok = true
					break
				}
			}
			if !ok {
				t.Fatalf("crash at call %d (keepUnsynced=%v): recovered state matches no prefix; vs latest: %s",
					n, keep, diff(out.acked(), got))
			}
		}
	}
}

// TestDiskFull fills the disk partway through the workload and checks that
// the database reports the error and that, once space is available again,
// every acknowledged write is still there.
func TestDiskFull(t *testing.T) {
	opts := crashOptions(Leveled, SyncAlways)
	for _, limit := range []int64{3 << 10, 9 << 10, 20 << 10, 40 << 10} {
		fs := vfs.NewFaultFS()
		fs.SetDiskLimit(limit)
		out := crashWorkload(fs, opts)
		fs.SetDiskLimit(0)
		got := recoveredState(t, fs, opts)
		want := out.acked()
		if !sameMap(got, want) && (out.inflight == nil || !sameMap(got, out.inflight.applyTo(want))) {
			t.Fatalf("limit %d: %s", limit, diff(want, got))
		}
	}
}

func TestWriteAfterLogFailureIsRejected(t *testing.T) {
	fs := vfs.NewFaultFS()
	db := mustOpen(t, smallOptions(fs, Leveled))
	defer db.Close()
	fs.SetDiskLimit(1)
	if err := db.Put([]byte("k"), []byte("v")); !errors.Is(err, vfs.ErrDiskFull) {
		t.Fatalf("first put: %v", err)
	}
	fs.SetDiskLimit(0)
	if err := db.Put([]byte("k2"), []byte("v")); err == nil {
		t.Fatal("database accepted a write after its log failed")
	}
}
