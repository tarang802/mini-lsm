package lsm

import (
	"time"

	"github.com/tarang802/mini-lsm/internal/sstable"
	"github.com/tarang802/mini-lsm/vfs"
)

// SyncPolicy controls when the write-ahead log is synced.
type SyncPolicy int

const (
	// SyncAlways syncs the log before acknowledging each write. Writers that
	// arrive while a sync is in progress share the next one. No acknowledged
	// write is lost in a crash. This is the default.
	SyncAlways SyncPolicy = iota
	// SyncBatch makes writers wait for a shared sync that runs at most once
	// per GroupCommitInterval. Acknowledged writes are durable, as with
	// SyncAlways, but each sync covers more writes at the cost of latency.
	SyncBatch
	// SyncNone never syncs the log on the write path. A crash can lose
	// recently acknowledged writes, but what survives is always a prefix of
	// the acknowledged writes: nothing is reordered or half applied. The log
	// is synced when it is retired and on Close.
	SyncNone
)

func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncBatch:
		return "batch"
	case SyncNone:
		return "none"
	}
	return "unknown"
}

// CompactionPolicy selects how tables are merged.
type CompactionPolicy int

const (
	// Leveled keeps levels 1 and below as sorted runs of non-overlapping
	// tables, each level ten times the size of the one above. This is the
	// default: lower read and space amplification, more rewriting.
	Leveled CompactionPolicy = iota
	// SizeTiered keeps every table in level 0 and merges runs of adjacent
	// tables of similar size. Each byte is rewritten fewer times, at the cost
	// of more tables to search and more space held by obsolete versions.
	SizeTiered
)

func (p CompactionPolicy) String() string {
	if p == SizeTiered {
		return "size-tiered"
	}
	return "leveled"
}

// Options configures a database. The zero value of every field selects its
// default.
type Options struct {
	FS vfs.FS // default vfs.Default()

	// MemtableSize is the memtable size at which it is frozen and flushed.
	MemtableSize int64 // default 4 MiB
	// MaxImmutableMemtables is how many frozen memtables may wait for a
	// flush before writers block.
	MaxImmutableMemtables int // default 2

	SyncPolicy          SyncPolicy
	GroupCommitInterval time.Duration // SyncBatch only; default 2ms

	// BloomBitsPerKey sizes each table's Bloom filter. Negative disables
	// filters.
	BloomBitsPerKey int // default 10
	BlockSize       int // default 4096; see docs/adr/0002-block-size.md

	Compaction CompactionPolicy
	// L0CompactionTrigger is the number of level-0 tables that starts a
	// level-0 compaction (leveled policy).
	L0CompactionTrigger int // default 4
	// L0SlowdownTrigger and L0StopTrigger throttle and then block writers
	// when level 0 holds this many tables and a compaction is pending.
	L0SlowdownTrigger int // default 8
	L0StopTrigger     int // default 12
	// LevelBaseBytes is the target size of level 1; each deeper level is
	// LevelMultiplier times larger.
	LevelBaseBytes  int64 // default 10 MiB
	LevelMultiplier int   // default 10
	// TargetFileSize is the size at which leveled compaction cuts a new
	// output table.
	TargetFileSize int64 // default 2 MiB
	// TieredMinMerge is the number of similar-sized adjacent tables that
	// triggers a size-tiered merge.
	TieredMinMerge int // default 4

	// MaxManifestSize is the manifest size at which a new manifest is
	// started from a snapshot of the current version.
	MaxManifestSize int64 // default 4 MiB

	// inline runs flushes and compactions on the calling goroutine instead
	// of in the background, which makes every run deterministic. Tests use
	// it to number crash points reproducibly.
	inline bool
}

func (o *Options) withDefaults() Options {
	var r Options
	if o != nil {
		r = *o
	}
	if r.FS == nil {
		r.FS = vfs.Default()
	}
	setDefault(&r.MemtableSize, 4<<20)
	setDefault(&r.MaxImmutableMemtables, 2)
	setDefault(&r.GroupCommitInterval, 2*time.Millisecond)
	if r.BloomBitsPerKey == 0 {
		r.BloomBitsPerKey = 10
	}
	setDefault(&r.BlockSize, sstable.DefaultBlockSize)
	setDefault(&r.L0CompactionTrigger, 4)
	setDefault(&r.L0SlowdownTrigger, 8)
	setDefault(&r.L0StopTrigger, 12)
	setDefault(&r.LevelBaseBytes, 10<<20)
	setDefault(&r.LevelMultiplier, 10)
	setDefault(&r.TargetFileSize, 2<<20)
	setDefault(&r.TieredMinMerge, 4)
	setDefault(&r.MaxManifestSize, 4<<20)
	return r
}

func setDefault[T int | int64 | time.Duration](v *T, def T) {
	if *v <= 0 {
		*v = def
	}
}
