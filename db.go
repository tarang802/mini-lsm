// Package lsm is an embedded key-value store built as a log-structured
// merge tree.
//
// Writes go to a write-ahead log and an in-memory skip list. Full memtables
// are flushed to immutable sorted tables, which background compaction merges
// into larger ones. A manifest records which tables are live; it is replaced
// atomically through the CURRENT file. Every log record, table block,
// manifest record and table footer carries a checksum that is verified on
// read.
package lsm

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/iter"
	"github.com/tarang802/mini-lsm/internal/manifest"
	"github.com/tarang802/mini-lsm/internal/memtable"
	"github.com/tarang802/mini-lsm/internal/sstable"
	"github.com/tarang802/mini-lsm/internal/wal"
	"github.com/tarang802/mini-lsm/vfs"
)

var (
	// ErrNotFound is returned by Get when the key has no value.
	ErrNotFound = errors.New("lsm: not found")
	// ErrClosed is returned by operations on a closed database.
	ErrClosed = errors.New("lsm: database closed")
	// ErrCorrupt is wrapped by every error caused by data that failed a
	// checksum or could not be decoded.
	ErrCorrupt = base.ErrCorrupt
)

// maxGroup bounds how many writes share one log write.
const maxGroup = 512

// DB is an open database. It is safe for concurrent use.
type DB struct {
	dir   string
	opts  Options
	fs    vfs.FS
	stats counters

	mu   sync.Mutex
	cond *sync.Cond // signalled whenever background work makes progress

	mem       *memtable.Memtable
	imms      []*immutable // frozen memtables, oldest first
	wal       *wal.Writer
	walNum    uint64
	vs        *versionSet
	snapshots map[*Snapshot]struct{}

	bgErr      error // first background or log error; the database is read-only after it
	closed     bool
	bgActive   bool   // a flush or compaction is running
	manual     bool   // a manual compaction has been requested
	manualDone uint64 // manual compactions finished

	lastSeq atomic.Uint64 // highest sequence number visible to readers

	writeCh   chan *writeReq
	closing   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	inlineMu  sync.Mutex // inline mode: serializes writers
}

type immutable struct {
	mem    *memtable.Memtable
	walNum uint64 // the log holding this memtable's writes
}

type writeReq struct {
	kind       base.Kind
	key, value []byte
	flush      bool // freeze and flush the memtable instead of writing
	done       chan error
}

// Open opens the database in dir, creating it if needed, and recovers any
// writes left in the log by a previous run.
func Open(dir string, opts *Options) (*DB, error) {
	o := opts.withDefaults()
	db := &DB{
		dir:       dir,
		opts:      o,
		fs:        o.FS,
		snapshots: map[*Snapshot]struct{}{},
		writeCh:   make(chan *writeReq),
		closing:   make(chan struct{}),
	}
	db.cond = sync.NewCond(&db.mu)
	db.vs = newVersionSet(db.fs, dir, &db.stats, o.MaxManifestSize)
	if err := db.recover(); err != nil {
		db.closeFiles()
		return nil, err
	}
	if !o.inline {
		db.wg.Add(2)
		go db.commitLoop()
		go db.backgroundLoop()
	}
	return db, nil
}

// recover loads the manifest, replays the logs it has not seen flushed,
// flushes what they held to a level-0 table, writes a fresh manifest, and
// deletes every file the new manifest does not reference.
func (db *DB) recover() error {
	if err := db.fs.MkdirAll(db.dir); err != nil {
		return err
	}
	vs := db.vs
	exists, err := vs.recover()
	if err != nil {
		return err
	}
	if !exists {
		vs.install(&version{})
	}
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	var logs []uint64
	for _, name := range names {
		typ, num := parseName(name)
		vs.nextFile = max(vs.nextFile, num+1) // never reuse a number found on disk
		if typ == typeLog && num >= vs.logNumber {
			logs = append(logs, num)
		}
	}
	slices.Sort(logs)

	// Replay stops at the first invalid record. Once a log has been cut
	// short, later logs are not replayed, so recovery never leaves a gap.
	mem := memtable.New()
	maxSeq := vs.lastSeq
	for _, num := range logs {
		truncated, err := wal.Replay(db.fs, logName(db.dir, num), func(r wal.Record) error {
			mem.Add(r.Seq, r.Kind, r.Key, r.Value)
			maxSeq = max(maxSeq, r.Seq)
			return nil
		})
		if err != nil {
			return fmt.Errorf("replaying log %d: %w", num, err)
		}
		if truncated {
			break
		}
	}

	walNum := vs.newFileNum()
	f, err := db.fs.Create(logName(db.dir, walNum))
	if err != nil {
		return err
	}
	db.wal, db.walNum, db.mem = wal.NewWriter(f), walNum, memtable.New()
	if err := db.fs.SyncDir(db.dir); err != nil {
		return err
	}

	e := &manifest.Edit{}
	if !mem.Empty() {
		fm, err := db.writeLevel0(vs.newFileNum(), mem)
		if err != nil {
			return err
		}
		e.Added = append(e.Added, fm.entry(0))
	}
	e.SetLogNumber(walNum)
	vs.lastSeq = maxSeq
	v, err := vs.apply(vs.current, e)
	if err != nil {
		return err
	}
	vs.install(v)
	vs.logNumber = walNum
	if err := vs.createManifest(); err != nil {
		return err
	}
	db.lastSeq.Store(maxSeq)
	db.removeUnreferenced()
	return nil
}

// removeUnreferenced deletes files left behind by earlier runs: retired logs,
// tables the manifest does not list, old manifests and temporary files.
func (db *DB) removeUnreferenced() {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return
	}
	live := map[uint64]bool{}
	for _, files := range db.vs.current.levels {
		for _, f := range files {
			live[f.num] = true
		}
	}
	for _, name := range names {
		typ, num := parseName(name)
		var stale bool
		switch typ {
		case typeLog:
			stale = num != db.walNum
		case typeTable:
			stale = !live[num]
		case typeManifest:
			stale = num != db.vs.manifestNum
		case typeTemp:
			stale = true
		}
		if stale {
			db.fs.Remove(filepath.Join(db.dir, name))
		}
	}
}

// Put sets key to value.
func (db *DB) Put(key, value []byte) error {
	return db.write(&writeReq{kind: base.KindPut, key: key, value: value})
}

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	return db.write(&writeReq{kind: base.KindDelete, key: key})
}

// Flush freezes the memtable and waits until it has been written to a table.
func (db *DB) Flush() error { return db.write(&writeReq{flush: true}) }

func (db *DB) write(r *writeReq) error {
	if db.opts.inline {
		db.inlineMu.Lock()
		defer db.inlineMu.Unlock()
		if db.isClosed() {
			return ErrClosed
		}
		return db.commit([]*writeReq{r})
	}
	r.done = make(chan error, 1)
	select {
	case db.writeCh <- r:
	case <-db.closing:
		return ErrClosed
	}
	return <-r.done
}

func (db *DB) isClosed() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closed
}

// commitLoop is the single goroutine that writes the log. It gathers every
// write waiting at the moment it is free into one group, so concurrent
// writers share a log write and a sync.
func (db *DB) commitLoop() {
	defer db.wg.Done()
	var lastSync time.Time
	for {
		var first *writeReq
		select {
		case first = <-db.writeCh:
		case <-db.closing:
			return
		}
		group := []*writeReq{first}
		if db.opts.SyncPolicy == SyncBatch && !first.flush {
			if wait := db.opts.GroupCommitInterval - time.Since(lastSync); wait > 0 {
				timer := time.NewTimer(wait)
			collect:
				for len(group) < maxGroup {
					select {
					case r := <-db.writeCh:
						group = append(group, r)
					case <-timer.C:
						break collect
					case <-db.closing:
						break collect
					}
				}
				timer.Stop()
			}
		}
	drain:
		for len(group) < maxGroup {
			select {
			case r := <-db.writeCh:
				group = append(group, r)
			default:
				break drain
			}
		}
		err := db.commit(group)
		lastSync = time.Now()
		for _, r := range group {
			r.done <- err
		}
	}
}

func (db *DB) commit(group []*writeReq) error {
	recs := make([]wal.Record, 0, len(group))
	flush := false
	for _, r := range group {
		if r.flush {
			flush = true
			continue
		}
		recs = append(recs, wal.Record{Kind: r.kind, Key: r.key, Value: r.value})
	}
	if len(recs) > 0 {
		if err := db.writeRecords(recs); err != nil {
			return err
		}
	}
	if flush {
		return db.flushMemtable()
	}
	return nil
}

// writeRecords logs recs, syncs according to the policy, and applies them to
// the memtable. Only the commit goroutine (or, inline, the writer holding
// inlineMu) calls it, so it is the only code that touches the log and adds
// to the memtable.
func (db *DB) writeRecords(recs []wal.Record) error {
	db.mu.Lock()
	if err := db.makeRoomForWrite(false); err != nil {
		db.mu.Unlock()
		return err
	}
	seq := db.lastSeq.Load()
	for i := range recs {
		seq++
		recs[i].Seq = seq
	}
	w, mem := db.wal, db.mem
	db.mu.Unlock()

	n, err := w.Add(recs)
	db.stats.walBytes.Add(int64(n))
	if err == nil && db.opts.SyncPolicy != SyncNone {
		err = w.Sync()
	}
	if err != nil {
		// The log may now end in a torn record. Appending after it would
		// hide later records from replay, so the database stops writing.
		db.mu.Lock()
		db.setErr(fmt.Errorf("lsm: writing log: %w", err))
		db.mu.Unlock()
		return err
	}
	db.stats.writeGroups.Add(1)
	for _, r := range recs {
		mem.Add(r.Seq, r.Kind, r.Key, r.Value)
		db.stats.userBytes.Add(int64(len(r.Key) + len(r.Value)))
	}
	db.lastSeq.Store(seq)
	return nil
}

// makeRoomForWrite makes sure the memtable can take another write: it
// freezes a full memtable and starts a new log, and throttles or blocks the
// writer while flushes or compactions are behind. With force it freezes the
// memtable even if it is not full. Called with db.mu held.
func (db *DB) makeRoomForWrite(force bool) error {
	allowDelay := !force
	for {
		l0 := len(db.vs.current.levels[0])
		switch {
		case db.bgErr != nil:
			return db.bgErr
		case db.closed:
			return ErrClosed
		case allowDelay && l0 >= db.opts.L0SlowdownTrigger && db.pickCompaction() != nil:
			// Level 0 is filling up. Give each write a short delay rather
			// than stopping writes outright later.
			db.stats.stallDelays.Add(1)
			db.mu.Unlock()
			time.Sleep(time.Millisecond)
			db.mu.Lock()
			allowDelay = false
		case !force && db.mem.ApproximateSize() < db.opts.MemtableSize:
			return nil
		case force && db.mem.Empty():
			return nil
		case len(db.imms) >= db.opts.MaxImmutableMemtables:
			db.stats.stallStops.Add(1)
			db.waitForBackground()
		case l0 >= db.opts.L0StopTrigger && db.pickCompaction() != nil:
			db.stats.stallStops.Add(1)
			db.waitForBackground()
		default:
			if err := db.rotateMemtable(); err != nil {
				db.setErr(err)
				return err
			}
			force = false
			db.scheduleBackground()
		}
	}
}

// rotateMemtable freezes the memtable and switches to a new log. The old log
// is synced first, so under every policy a later log never holds writes that
// an earlier one is missing.
func (db *DB) rotateMemtable() error {
	if err := db.wal.Sync(); err != nil {
		return fmt.Errorf("lsm: syncing log: %w", err)
	}
	num := db.vs.newFileNum()
	f, err := db.fs.Create(logName(db.dir, num))
	if err != nil {
		return err
	}
	if err := db.fs.SyncDir(db.dir); err != nil {
		f.Close()
		return err
	}
	db.wal.Close()
	db.imms = append(db.imms, &immutable{mem: db.mem, walNum: db.walNum})
	db.mem, db.wal, db.walNum = memtable.New(), wal.NewWriter(f), num
	return nil
}

// flushMemtable freezes the memtable and waits until every frozen memtable
// has been flushed.
func (db *DB) flushMemtable() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoomForWrite(true); err != nil {
		return err
	}
	for len(db.imms) > 0 && db.bgErr == nil && !db.closed {
		db.waitForBackground()
	}
	if db.closed && db.bgErr == nil {
		return ErrClosed
	}
	return db.bgErr
}

func (db *DB) setErr(err error) {
	if db.bgErr == nil {
		db.bgErr = err
	}
	db.cond.Broadcast()
}

// scheduleBackground tells the background goroutine there may be work. In
// inline mode it does the work now. Called with db.mu held.
func (db *DB) scheduleBackground() {
	if db.opts.inline {
		db.runBackgroundInline()
		return
	}
	db.cond.Broadcast()
}

// waitForBackground blocks until background work makes progress. Called
// with db.mu held.
func (db *DB) waitForBackground() {
	if db.opts.inline {
		db.runBackgroundInline()
		return
	}
	db.cond.Wait()
}

func (db *DB) runBackgroundInline() {
	if db.bgActive {
		return
	}
	db.bgActive = true
	for db.bgErr == nil && db.backgroundStep() {
	}
	db.bgActive = false
	db.cond.Broadcast()
}

func (db *DB) hasBackgroundWork() bool {
	return len(db.imms) > 0 || db.manual || db.pickCompaction() != nil
}

// backgroundLoop runs flushes and compactions one at a time.
func (db *DB) backgroundLoop() {
	defer db.wg.Done()
	db.mu.Lock()
	defer db.mu.Unlock()
	for {
		for !db.closed && (db.bgErr != nil || !db.hasBackgroundWork()) {
			db.cond.Wait()
		}
		if db.closed {
			return
		}
		db.bgActive = true
		db.backgroundStep()
		db.bgActive = false
		db.cond.Broadcast()
	}
}

// backgroundStep runs one unit of background work, flushes first. It reports
// whether there was any. Called with db.mu held; releases it during I/O.
func (db *DB) backgroundStep() bool {
	switch {
	case len(db.imms) > 0:
		db.flushOldest()
	case db.manual:
		db.manual = false
		if c := db.manualCompaction(); c != nil {
			db.runCompaction(c)
		}
		db.manualDone++
	default:
		c := db.pickCompaction()
		if c == nil {
			return false
		}
		db.runCompaction(c)
	}
	return true
}

// flushOldest writes the oldest frozen memtable to a level-0 table, records
// it in the manifest together with the new log number, and deletes the log.
func (db *DB) flushOldest() {
	imm := db.imms[0]
	num := db.vs.newFileNum()
	db.mu.Unlock()
	fm, err := db.writeLevel0(num, imm.mem)
	db.mu.Lock()
	if err != nil {
		db.setErr(fmt.Errorf("lsm: flush: %w", err))
		return
	}
	e := &manifest.Edit{}
	if fm != nil {
		e.Added = append(e.Added, fm.entry(0))
	}
	logNum := db.walNum
	if len(db.imms) > 1 {
		logNum = db.imms[1].walNum
	}
	e.SetLogNumber(logNum)
	db.vs.lastSeq = max(db.vs.lastSeq, db.lastSeq.Load())
	if err := db.vs.logAndApply(e); err != nil {
		db.setErr(fmt.Errorf("lsm: flush: %w", err))
		return
	}
	db.imms = db.imms[1:]
	db.stats.flushes.Add(1)
	db.fs.Remove(logName(db.dir, imm.walNum))
	db.deleteObsoleteFiles()
}

// writeLevel0 writes mem to table num and syncs it and the directory. It
// returns nil if mem is empty.
func (db *DB) writeLevel0(num uint64, mem *memtable.Memtable) (*fileMeta, error) {
	it := mem.NewIterator()
	it.First()
	if !it.Valid() {
		return nil, nil
	}
	out, err := db.createTable(num)
	if err != nil {
		return nil, err
	}
	for ; it.Valid(); it.Next() {
		if err := out.w.Add(it.Key(), it.Value()); err != nil {
			out.abandon()
			return nil, err
		}
	}
	fm, err := out.finish()
	if err != nil {
		return nil, err
	}
	if err := db.fs.SyncDir(db.dir); err != nil {
		return nil, err
	}
	db.stats.flushBytes.Add(int64(fm.size))
	return fm, nil
}

type tableOutput struct {
	num uint64
	f   vfs.File
	w   *sstable.Writer
}

func (db *DB) createTable(num uint64) (*tableOutput, error) {
	f, err := db.fs.Create(tableName(db.dir, num))
	if err != nil {
		return nil, err
	}
	return &tableOutput{num: num, f: f, w: sstable.NewWriter(f, sstable.WriterOptions{
		BlockSize:       db.opts.BlockSize,
		BloomBitsPerKey: db.opts.BloomBitsPerKey,
	})}, nil
}

func (o *tableOutput) finish() (*fileMeta, error) {
	meta, err := o.w.Finish()
	if cerr := o.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	return &fileMeta{
		num: o.num, size: meta.Size,
		smallest: meta.Smallest, largest: meta.Largest,
		smallestSeq: meta.SmallestSeq, largestSeq: meta.LargestSeq,
	}, nil
}

func (o *tableOutput) abandon() { o.f.Close() }

// tableReader returns the open reader for f, opening it on first use.
func (db *DB) tableReader(f *fileMeta) (*sstable.Reader, error) {
	f.once.Do(func() {
		name := tableName(db.dir, f.num)
		file, err := db.fs.Open(name)
		if err != nil {
			f.openErr = err
			return
		}
		r, err := sstable.Open(file, name)
		if err != nil {
			file.Close()
			f.openErr = err
			return
		}
		f.reader = r
	})
	return f.reader, f.openErr
}

// deleteObsoleteFiles closes and removes tables no live version references.
// Called with db.mu held.
func (db *DB) deleteObsoleteFiles() {
	for _, f := range db.vs.obsolete {
		if f.reader != nil {
			f.reader.Close()
		}
		db.fs.Remove(tableName(db.dir, f.num))
	}
	db.vs.obsolete = nil
}

// acquire returns the memtables and a reference to the current version.
func (db *DB) acquire() (*memtable.Memtable, []*immutable, *version, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, nil, nil, ErrClosed
	}
	v := db.vs.current
	db.vs.ref(v)
	return db.mem, slices.Clone(db.imms), v, nil
}

func (db *DB) release(v *version) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.vs.unref(v)
	db.deleteObsoleteFiles()
}

// Get returns the value of key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) { return db.get(key, db.lastSeq.Load()) }

func (db *DB) get(key []byte, seq uint64) ([]byte, error) {
	mem, imms, v, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer db.release(v)
	db.stats.gets.Add(1)
	if value, kind, ok := mem.Get(key, seq); ok {
		return result(value, kind)
	}
	for i := len(imms) - 1; i >= 0; i-- {
		if value, kind, ok := imms[i].mem.Get(key, seq); ok {
			return result(value, kind)
		}
	}
	search := base.SearchKey(key, seq)
	for _, f := range v.levels[0] {
		if value, kind, ok, err := db.probe(f, key, search); err != nil || ok {
			if err != nil {
				return nil, err
			}
			return result(value, kind)
		}
	}
	for level := 1; level < numLevels; level++ {
		files := v.levels[level]
		i := sort.Search(len(files), func(i int) bool {
			return string(base.UserKey(files[i].largest)) >= string(key)
		})
		if i == len(files) {
			continue
		}
		if value, kind, ok, err := db.probe(files[i], key, search); err != nil || ok {
			if err != nil {
				return nil, err
			}
			return result(value, kind)
		}
	}
	return nil, ErrNotFound
}

// probe looks for key in one table, consulting the Bloom filter first.
func (db *DB) probe(f *fileMeta, key, search []byte) ([]byte, base.Kind, bool, error) {
	if !f.containsUser(key) {
		return nil, 0, false, nil
	}
	r, err := db.tableReader(f)
	if err != nil {
		return nil, 0, false, err
	}
	db.stats.filesProbed.Add(1)
	if !r.MayContain(key) {
		db.stats.bloomSkips.Add(1)
		return nil, 0, false, nil
	}
	it := r.NewIterator()
	it.SeekGE(search)
	db.stats.blocksRead.Add(int64(it.BlocksLoaded))
	if err := it.Err(); err != nil {
		return nil, 0, false, err
	}
	if !it.Valid() {
		return nil, 0, false, nil
	}
	ukey, _, kind, _ := base.ParseKey(it.Key())
	if string(ukey) != string(key) {
		return nil, 0, false, nil
	}
	return it.Value(), kind, true, nil
}

func result(value []byte, kind base.Kind) ([]byte, error) {
	if kind == base.KindDelete {
		return nil, ErrNotFound
	}
	return append([]byte{}, value...), nil
}

// newMergedIterator returns an iterator over every entry in the memtables
// and tables of v, newest version of each key first.
func (db *DB) newMergedIterator(mem *memtable.Memtable, imms []*immutable, v *version) (*iter.Merging, error) {
	children := []iter.Iterator{mem.NewIterator()}
	for i := len(imms) - 1; i >= 0; i-- {
		children = append(children, imms[i].mem.NewIterator())
	}
	for _, files := range v.levels {
		for _, f := range files {
			r, err := db.tableReader(f)
			if err != nil {
				return nil, err
			}
			children = append(children, r.NewIterator())
		}
	}
	return iter.NewMerging(children...), nil
}

// Close waits for running background work, syncs the log and closes every
// file. Writes in the memtable are recovered from the log on the next Open.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	db.closeOnce.Do(func() { close(db.closing) })
	db.inlineMu.Lock() // wait for an inline writer to finish
	db.inlineMu.Unlock()
	db.wg.Wait()

	db.mu.Lock()
	defer db.mu.Unlock()
	err := db.bgErr
	if db.wal != nil && err == nil {
		err = db.wal.Sync()
	}
	db.closeFiles()
	return err
}

func (db *DB) closeFiles() {
	if db.wal != nil {
		db.wal.Close()
	}
	if db.vs.current != nil {
		for _, files := range db.vs.current.levels {
			for _, f := range files {
				if f.reader != nil {
					f.reader.Close()
				}
			}
		}
	}
	if db.vs.manifest != nil {
		db.vs.manifest.Close()
	}
}
