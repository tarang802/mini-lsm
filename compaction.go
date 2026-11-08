package lsm

import (
	"bytes"
	"fmt"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/iter"
	"github.com/tarang802/mini-lsm/internal/manifest"
)

// maxTieredMerge bounds how many tables one size-tiered merge takes.
const maxTieredMerge = 32

type compactionInput struct {
	level int
	files []*fileMeta
}

// compaction merges its inputs into new tables at outputLevel.
type compaction struct {
	inputs      []compactionInput
	outputLevel int
	// below holds every table outside the inputs that may contain data older
	// than the inputs. A tombstone can only be dropped if none of them
	// covers its key.
	below []*fileMeta
	// targetSize is the size at which a new output table is started; zero
	// writes a single table.
	targetSize uint64
	// pointerLevel, if positive, is the level whose compact pointer moves
	// past this compaction's input.
	pointerLevel int
}

// isBaseLevelForKey reports whether no table below the compaction can hold
// an older version of ukey.
func (c *compaction) isBaseLevelForKey(ukey []byte) bool {
	for _, f := range c.below {
		if f.containsUser(ukey) {
			return false
		}
	}
	return true
}

func userRange(files []*fileMeta) (lo, hi []byte) {
	for i, f := range files {
		s, l := base.UserKey(f.smallest), base.UserKey(f.largest)
		if i == 0 || bytes.Compare(s, lo) < 0 {
			lo = s
		}
		if i == 0 || bytes.Compare(l, hi) > 0 {
			hi = l
		}
	}
	return lo, hi
}

func filesFrom(v *version, level int) []*fileMeta {
	var out []*fileMeta
	for l := level; l < numLevels; l++ {
		out = append(out, v.levels[l]...)
	}
	return out
}

// pickCompaction returns the next compaction the policy wants, or nil.
// Called with db.mu held.
func (db *DB) pickCompaction() *compaction {
	v := db.vs.current
	if db.opts.Compaction == SizeTiered {
		return db.pickTiered(v)
	}
	return db.pickLeveled(v)
}

func (db *DB) maxBytesForLevel(level int) float64 {
	n := float64(db.opts.LevelBaseBytes)
	for l := 1; l < level; l++ {
		n *= float64(db.opts.LevelMultiplier)
	}
	return n
}

// pickLeveled compacts all of level 0 into level 1 once level 0 has enough
// tables; otherwise it picks the level furthest over its target size and
// merges one of its tables into the next level, rotating through the level's
// key space.
func (db *DB) pickLeveled(v *version) *compaction {
	if len(v.levels[0]) >= db.opts.L0CompactionTrigger {
		in0 := append([]*fileMeta(nil), v.levels[0]...)
		lo, hi := userRange(in0)
		return &compaction{
			inputs:      []compactionInput{{0, in0}, {1, v.overlapping(1, lo, hi)}},
			outputLevel: 1,
			below:       filesFrom(v, 2),
			targetSize:  uint64(db.opts.TargetFileSize),
		}
	}
	best, bestScore := -1, 1.0
	for level := 1; level < numLevels-1; level++ {
		if score := float64(v.levelBytes(level)) / db.maxBytesForLevel(level); score > bestScore {
			best, bestScore = level, score
		}
	}
	if best < 0 {
		return nil
	}
	files := v.levels[best]
	pick := files[0]
	if ptr := db.vs.compactPointer[best]; ptr != nil {
		for _, f := range files {
			if base.Compare(f.largest, ptr) > 0 {
				pick = f
				break
			}
		}
	}
	lo, hi := userRange([]*fileMeta{pick})
	return &compaction{
		inputs:       []compactionInput{{best, []*fileMeta{pick}}, {best + 1, v.overlapping(best+1, lo, hi)}},
		outputLevel:  best + 1,
		below:        filesFrom(v, best+2),
		targetSize:   uint64(db.opts.TargetFileSize),
		pointerLevel: best,
	}
}

// pickTiered finds a run of at least TieredMinMerge adjacent level-0 tables
// whose sizes are within a factor of 1.5 of the run's average, and merges
// them into one table. Merging only adjacent tables keeps level 0 ordered by
// age, so reads can still stop at the first table holding a key.
func (db *DB) pickTiered(v *version) *compaction {
	files := v.levels[0] // newest first
	for i := 0; i < len(files); i++ {
		j, sum := i+1, files[i].size
		for j < len(files) && j-i < maxTieredMerge {
			avg := float64(sum) / float64(j-i)
			if s := float64(files[j].size); s < avg/1.5 || s > avg*1.5 {
				break
			}
			sum += files[j].size
			j++
		}
		if j-i >= db.opts.TieredMinMerge {
			return &compaction{
				inputs:      []compactionInput{{0, append([]*fileMeta(nil), files[i:j]...)}},
				outputLevel: 0,
				below:       append([]*fileMeta(nil), files[j:]...),
			}
		}
	}
	return nil
}

// manualCompaction merges every table into the bottom level (level 0 for the
// size-tiered policy), which drops every tombstone no snapshot needs.
func (db *DB) manualCompaction() *compaction {
	v := db.vs.current
	c := &compaction{outputLevel: numLevels - 1, targetSize: uint64(db.opts.TargetFileSize)}
	if db.opts.Compaction == SizeTiered {
		c.outputLevel, c.targetSize = 0, 0
	}
	for level, files := range v.levels {
		if len(files) > 0 {
			c.inputs = append(c.inputs, compactionInput{level, append([]*fileMeta(nil), files...)})
		}
	}
	if len(c.inputs) == 0 {
		return nil
	}
	return c
}

// Compact flushes the memtable and merges every table into the bottom level.
func (db *DB) Compact() error {
	if err := db.Flush(); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.opts.inline {
		if c := db.manualCompaction(); c != nil {
			db.runCompaction(c)
		}
		return db.bgErr
	}
	target := db.manualDone + 1
	db.manual = true
	db.cond.Broadcast()
	for db.manualDone < target && db.bgErr == nil && !db.closed {
		db.cond.Wait()
	}
	if db.bgErr == nil && db.manualDone < target {
		return ErrClosed
	}
	return db.bgErr
}

// WaitIdle blocks until no flush or compaction is running or pending, which
// is useful before measuring the database at rest.
func (db *DB) WaitIdle() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for !db.closed && db.bgErr == nil && (db.bgActive || db.hasBackgroundWork()) {
		db.waitForBackground()
	}
	if db.bgErr == nil && db.closed {
		return ErrClosed
	}
	return db.bgErr
}

func (db *DB) smallestSnapshot() uint64 {
	s := db.lastSeq.Load()
	for snap := range db.snapshots {
		s = min(s, snap.seq)
	}
	return s
}

// runCompaction merges c's inputs, installs the result with one manifest
// edit, and deletes the inputs once no reader holds them. Called with db.mu
// held; releases it while merging.
func (db *DB) runCompaction(c *compaction) {
	smallestSnap := db.smallestSnapshot()
	v := db.vs.current
	db.vs.ref(v)
	db.mu.Unlock()
	outs, err := db.mergeInputs(c, smallestSnap)
	db.mu.Lock()
	db.vs.unref(v)
	if err != nil {
		db.setErr(fmt.Errorf("lsm: compaction: %w", err))
		return
	}
	e := &manifest.Edit{}
	var read uint64
	for _, in := range c.inputs {
		for _, f := range in.files {
			e.Deleted = append(e.Deleted, manifest.DeletedFile{Level: in.level, Num: f.num})
			read += f.size
		}
	}
	var written uint64
	for _, f := range outs {
		e.Added = append(e.Added, f.entry(c.outputLevel))
		written += f.size
	}
	if err := db.vs.logAndApply(e); err != nil {
		db.setErr(fmt.Errorf("lsm: compaction: %w", err))
		return
	}
	if c.pointerLevel > 0 {
		db.vs.compactPointer[c.pointerLevel] = append([]byte(nil), c.inputs[0].files[0].largest...)
	}
	db.stats.compactions.Add(1)
	db.stats.compactionBytesRead.Add(int64(read))
	db.stats.compactionBytesWritten.Add(int64(written))
	db.deleteObsoleteFiles()
}

// flushPending flushes frozen memtables from inside a running compaction, so
// a long compaction does not stop memtables from draining. The flushed tables
// land in level 0 above the compaction's inputs and outputs, which keeps
// every ordering the compaction relies on.
func (db *DB) flushPending() {
	db.mu.Lock()
	defer db.mu.Unlock()
	for len(db.imms) > 0 && db.bgErr == nil && !db.closed {
		db.flushOldest()
		db.cond.Broadcast()
	}
}

// mergeInputs streams c's inputs through a merging iterator and writes the
// surviving entries. For each user key it keeps every version newer than the
// oldest snapshot and the newest version at or below it; a tombstone at or
// below the oldest snapshot is dropped too if nothing older can exist below.
func (db *DB) mergeInputs(c *compaction, smallestSnap uint64) ([]*fileMeta, error) {
	var children []iter.Iterator
	for _, in := range c.inputs {
		for _, f := range in.files {
			r, err := db.tableReader(f)
			if err != nil {
				return nil, err
			}
			children = append(children, r.NewIterator())
		}
	}
	m := iter.NewMerging(children...)
	defer m.Close()

	var (
		outs     []*fileMeta
		cur      *tableOutput
		curUser  []byte
		hasUser  bool
		lastSeq  uint64 // sequence of the previous entry for curUser
		lastUser []byte // user key of the last entry written
	)
	fail := func(err error) ([]*fileMeta, error) {
		if cur != nil {
			cur.abandon()
		}
		return nil, err
	}
	n := 0
	for m.First(); m.Valid(); m.Next() {
		if n++; n%256 == 0 {
			db.flushPending()
		}
		ik := m.Key()
		ukey, seq, kind, ok := base.ParseKey(ik)
		if !ok {
			return fail(fmt.Errorf("%w: invalid internal key in compaction input", base.ErrCorrupt))
		}
		if !hasUser || !bytes.Equal(ukey, curUser) {
			curUser = append(curUser[:0], ukey...)
			hasUser = true
			lastSeq = base.MaxSeq + 1 // no newer entry for this key yet
		}
		drop := false
		switch {
		case lastSeq <= smallestSnap:
			// A newer entry for this key is visible to every snapshot.
			drop = true
			db.stats.versionsDropped.Add(1)
		case kind == base.KindDelete && seq <= smallestSnap && c.isBaseLevelForKey(ukey):
			drop = true
			db.stats.tombstonesDropped.Add(1)
		}
		lastSeq = seq
		if drop {
			continue
		}
		// Cut a new table only between user keys, so a level never has two
		// tables sharing a key.
		if cur != nil && c.targetSize > 0 && cur.w.EstimatedSize() >= c.targetSize && !bytes.Equal(ukey, lastUser) {
			f, err := cur.finish()
			cur = nil
			if err != nil {
				return fail(err)
			}
			outs = append(outs, f)
		}
		if cur == nil {
			db.mu.Lock()
			num := db.vs.newFileNum()
			db.mu.Unlock()
			var err error
			if cur, err = db.createTable(num); err != nil {
				return fail(err)
			}
		}
		if err := cur.w.Add(ik, m.Value()); err != nil {
			return fail(err)
		}
		lastUser = append(lastUser[:0], ukey...)
	}
	if err := m.Err(); err != nil {
		return fail(err)
	}
	if cur != nil {
		f, err := cur.finish()
		if err != nil {
			return nil, err
		}
		outs = append(outs, f)
	}
	if len(outs) > 0 {
		if err := db.fs.SyncDir(db.dir); err != nil {
			return nil, err
		}
	}
	return outs, nil
}
