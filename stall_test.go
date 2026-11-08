package lsm

import (
	"bytes"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarang802/mini-lsm/vfs"
)

// TestWritersStallWhenFlushFallsBehind blocks every table write, so no
// memtable can be flushed, and checks that writers stop once the frozen
// memtables are full instead of letting memory grow, then resume when the
// flush is allowed to finish.
func TestWritersStallWhenFlushFallsBehind(t *testing.T) {
	fs := vfs.NewFaultFS()
	gate := make(chan struct{})
	opts := &Options{FS: fs, MemtableSize: 4 << 10, MaxImmutableMemtables: 1, BlockSize: 256}
	db := mustOpen(t, opts)
	fs.SetHook(func(op vfs.Op, name string) {
		if strings.HasSuffix(name, ".sst") {
			<-gate
		}
	})

	const total = 2000
	var written atomic.Int64
	done := make(chan error, 1)
	go func() {
		value := bytes.Repeat([]byte("v"), 100)
		for i := 0; i < total; i++ {
			if err := db.Put([]byte(fmt.Sprintf("key-%05d", i)), value); err != nil {
				done <- err
				return
			}
			written.Add(1)
		}
		done <- nil
	}()

	// Wait until the writer stops making progress.
	last, still := int64(-1), 0
	for deadline := time.Now().Add(10 * time.Second); still < 4; {
		if time.Now().After(deadline) {
			t.Fatal("writer never stalled")
		}
		time.Sleep(50 * time.Millisecond)
		if n := written.Load(); n == last {
			still++
		} else {
			last, still = n, 0
		}
	}

	s := db.Stats()
	if last >= total {
		t.Fatal("writer finished although no flush could complete")
	}
	if s.StallStops == 0 {
		t.Fatal("no stall recorded")
	}
	// One active and one frozen memtable, each allowed to overshoot by a
	// single write.
	limit := int64(opts.MaxImmutableMemtables+1) * (opts.MemtableSize + 512)
	if s.MemtableBytes > limit {
		t.Fatalf("memtables hold %d bytes while stalled, limit %d", s.MemtableBytes, limit)
	}
	t.Logf("stalled after %d writes holding %d memtable bytes", last, s.MemtableBytes)

	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, ok := get(t, db, fmt.Sprintf("key-%05d", total-1)); !ok {
		t.Fatal("last write missing")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestLevel0BacklogThrottlesWriters slows every table write so compaction
// falls behind the flushes running inside it. Level 0 piles up, and writers
// must be slowed and then stopped at the configured thresholds.
func TestLevel0BacklogThrottlesWriters(t *testing.T) {
	fs := vfs.NewFaultFS()
	var slow atomic.Bool
	slow.Store(true)
	opts := &Options{
		FS: fs, MemtableSize: 2 << 10, BlockSize: 256,
		L0CompactionTrigger: 2, L0SlowdownTrigger: 3, L0StopTrigger: 5,
	}
	db := mustOpen(t, opts)
	fs.SetHook(func(op vfs.Op, name string) {
		if strings.HasSuffix(name, ".sst") && slow.Load() {
			time.Sleep(2 * time.Millisecond)
		}
	})

	done := make(chan error, 1)
	go func() {
		value := bytes.Repeat([]byte("v"), 100)
		for i := 0; i < 4000; i++ {
			if err := db.Put([]byte(fmt.Sprintf("key-%05d", i%1500)), value); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	maxL0 := 0
	for deadline := time.Now().Add(20 * time.Second); ; {
		s := db.Stats()
		maxL0 = max(maxL0, s.Levels[0].Files)
		if maxL0 >= opts.L0StopTrigger && s.StallDelays > 0 && s.StallStops > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("level 0 peaked at %d tables, %d delays, %d stops", maxL0, s.StallDelays, s.StallStops)
		}
		time.Sleep(5 * time.Millisecond)
	}
	slow.Store(false)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s := db.Stats()
	if s.Levels[0].Files > opts.L0StopTrigger+opts.MaxImmutableMemtables {
		t.Fatalf("level 0 grew to %d tables past the stop trigger", s.Levels[0].Files)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
