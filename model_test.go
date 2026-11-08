package lsm

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/tarang802/mini-lsm/vfs"
)

var (
	modelSeed  = flag.Uint64("seed", 0, "run TestModel with only this seed")
	modelSeeds = flag.Int("seeds", 60, "number of seeds TestModel runs")
	modelOps   = flag.Int("ops", 400, "operations per TestModel seed")
)

// TestModel drives the database with random puts, deletes, gets, scans,
// flushes, compactions, snapshots, clean reopens and crashes, and checks
// every result against a plain map. Each seed alternates the sync and
// compaction policies. A failure prints the seed; rerun it with
//
//	go test -run TestModel -seed=N
func TestModel(t *testing.T) {
	var seeds []uint64
	if *modelSeed != 0 {
		seeds = []uint64{*modelSeed}
	} else {
		n := *modelSeeds
		if testing.Short() {
			n = 10
		}
		for i := 1; i <= n; i++ {
			seeds = append(seeds, uint64(i))
		}
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("panic: %v", r)
				}
				if t.Failed() {
					t.Logf("reproduce with: go test -run TestModel -seed=%d", seed)
				}
			}()
			newModelRun(t, seed).run(*modelOps)
		})
	}
}

type modelSnapshot struct {
	snap  *Snapshot
	state map[string]string
}

type modelRun struct {
	t     *testing.T
	rnd   *rand.Rand
	fs    *vfs.FaultFS
	opts  Options
	db    *DB
	state map[string]string // acknowledged contents
	// history holds every state since the last point the model knows is
	// durable. Under SyncNone a crash may recover any of them.
	history []map[string]string
	snaps   []modelSnapshot
	armed   bool
}

func newModelRun(t *testing.T, seed uint64) *modelRun {
	r := &modelRun{
		t:     t,
		rnd:   rand.New(rand.NewPCG(seed, seed^0x5eed)),
		fs:    vfs.NewFaultFS(),
		state: map[string]string{},
	}
	r.opts = *smallOptions(nil, policies[(seed/2)%2])
	r.opts.SyncPolicy = []SyncPolicy{SyncAlways, SyncNone}[seed%2]
	r.history = []map[string]string{{}}
	r.reopen()
	t.Logf("sync=%s compaction=%s", r.opts.SyncPolicy, r.opts.Compaction)
	return r
}

func (r *modelRun) key() string { return fmt.Sprintf("k%03d", r.rnd.IntN(64)) }

func (r *modelRun) reopen() {
	r.opts.FS = r.fs
	db, err := Open("db", &r.opts)
	if err != nil {
		if r.fs.Crashed() {
			r.db = nil
			r.crashed(nil)
			return
		}
		r.t.Fatalf("open: %v", err)
	}
	r.db = db
}

func (r *modelRun) run(ops int) {
	for i := 0; i < ops; i++ {
		switch p := r.rnd.IntN(100); {
		case p < 35:
			m := mutation{key: r.key(), value: fmt.Sprintf("v%d-%d", i, r.rnd.IntN(1e6))}
			m.value += string(bytes.Repeat([]byte{'.'}, r.rnd.IntN(64)))
			r.mutate(m, r.db.Put([]byte(m.key), []byte(m.value)))
		case p < 50:
			m := mutation{key: r.key(), del: true}
			r.mutate(m, r.db.Delete([]byte(m.key)))
		case p < 62:
			r.checkGet(r.db, r.key(), r.state)
		case p < 70:
			r.checkScan()
		case p < 74:
			r.background(r.db.Flush())
		case p < 76:
			r.background(r.db.Compact())
		case p < 80:
			if len(r.snaps) < 3 {
				r.snaps = append(r.snaps, modelSnapshot{r.db.Snapshot(), maps.Clone(r.state)})
			}
		case p < 85:
			if len(r.snaps) > 0 {
				i := r.rnd.IntN(len(r.snaps))
				s := r.snaps[i]
				r.checkGet(s.snap, r.key(), s.state)
				if got := scan(r.t, s.snap.NewIterator(nil, nil)); !sameMap(got, s.state) {
					r.t.Fatalf("op %d: snapshot scan: %s", i, diff(s.state, got))
				}
				s.snap.Release()
				r.snaps = append(r.snaps[:i], r.snaps[i+1:]...)
			}
		case p < 89:
			r.releaseSnapshots()
			if err := r.db.Close(); err != nil {
				if !r.fs.Crashed() {
					r.t.Fatalf("close: %v", err)
				}
				r.db = nil
				r.crashed(nil)
				continue
			}
			r.history = []map[string]string{maps.Clone(r.state)}
			r.reopen()
		case p < 94:
			r.fs.CrashNow()
			r.crashed(nil)
		default:
			if !r.armed {
				r.fs.CrashAt(r.fs.Ops()+1+r.rnd.IntN(40), r.rnd.IntN(64))
				r.armed = true
			}
		}
	}
	r.releaseSnapshots()
	if r.db != nil {
		r.db.Close()
	}
}

func (r *modelRun) mutate(m mutation, err error) {
	if err != nil {
		if !r.fs.Crashed() {
			r.t.Fatalf("%+v: %v", m, err)
		}
		r.crashed(&m)
		return
	}
	r.state = m.applyTo(r.state)
	if r.opts.SyncPolicy == SyncNone {
		r.history = append(r.history, r.state)
	} else {
		r.history = []map[string]string{r.state}
	}
}

func (r *modelRun) background(err error) {
	if err != nil {
		if !r.fs.Crashed() {
			r.t.Fatalf("flush or compaction: %v", err)
		}
		r.crashed(nil)
	}
}

func (r *modelRun) checkGet(db interface{ Get([]byte) ([]byte, error) }, key string, state map[string]string) {
	v, err := db.Get([]byte(key))
	want, ok := state[key]
	switch {
	case errors.Is(err, ErrNotFound):
		if ok {
			r.t.Fatalf("get %q: not found, want %q", key, want)
		}
	case err != nil:
		r.t.Fatalf("get %q: %v", key, err)
	case !ok || string(v) != want:
		r.t.Fatalf("get %q = %q, want %q (present=%v)", key, v, want, ok)
	}
}

func (r *modelRun) checkScan() {
	lo, hi := r.key(), r.key()
	if lo > hi {
		lo, hi = hi, lo
	}
	want := map[string]string{}
	for k, v := range r.state {
		if k >= lo && k < hi {
			want[k] = v
		}
	}
	if got := scan(r.t, r.db.NewIterator([]byte(lo), []byte(hi))); !sameMap(got, want) {
		r.t.Fatalf("scan [%s, %s): %s", lo, hi, diff(want, got))
	}
}

func (r *modelRun) releaseSnapshots() {
	for _, s := range r.snaps {
		s.snap.Release()
	}
	r.snaps = nil
}

// crashed handles a simulated crash: it abandons the open database, reboots
// the filesystem (randomly keeping or dropping unsynced data), reopens, and
// checks that the recovered contents are allowed by the sync policy.
func (r *modelRun) crashed(inflight *mutation) {
	r.releaseSnapshots()
	if r.db != nil {
		r.db.Close()
		r.db = nil
	}
	keep := r.rnd.IntN(2) == 0
	r.fs = r.fs.Reboot(keep)
	r.armed = false
	r.reopen()

	got := scan(r.t, r.db.NewIterator(nil, nil))
	candidates := r.history
	if inflight != nil {
		candidates = append(candidates, inflight.applyTo(r.state))
	}
	for _, c := range candidates {
		if sameMap(got, c) {
			r.state = got
			r.history = []map[string]string{got}
			return
		}
	}
	r.t.Fatalf("after crash (keepUnsynced=%v, sync=%s): recovered state is not allowed; vs acknowledged: %s",
		keep, r.opts.SyncPolicy, diff(r.state, got))
}
