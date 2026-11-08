package lsm

import "sync/atomic"

type counters struct {
	userBytes, walBytes, flushBytes, manifestBytes  atomic.Int64
	compactionBytesRead, compactionBytesWritten     atomic.Int64
	flushes, compactions, stallDelays, stallStops   atomic.Int64
	gets, filesProbed, bloomSkips, blocksRead       atomic.Int64
	tombstonesDropped, versionsDropped, writeGroups atomic.Int64
}

// LevelStats describes one level.
type LevelStats struct {
	Files int
	Bytes int64
}

// Stats is a snapshot of the engine's counters.
type Stats struct {
	// UserBytes counts the key and value bytes passed to Put and Delete.
	UserBytes int64
	// Bytes written to disk, by destination.
	WALBytes, FlushBytes, CompactionBytesWritten, ManifestBytes int64
	CompactionBytesRead                                         int64

	Flushes, Compactions int64
	// WriteGroups counts log writes; each covers one or more Put/Delete calls.
	WriteGroups int64
	// StallDelays counts writes slowed because level 0 is filling up;
	// StallStops counts times a writer blocked waiting for a flush or
	// compaction.
	StallDelays, StallStops int64
	// TombstonesDropped and VersionsDropped count entries compaction
	// discarded.
	TombstonesDropped, VersionsDropped int64

	// Gets counts point reads. FilesProbed counts tables whose key range
	// covered a lookup; BloomSkips counts the probes a filter answered
	// without reading a block; BlocksRead counts data blocks read.
	Gets, FilesProbed, BloomSkips, BlocksRead int64

	Levels        [numLevels]LevelStats
	MemtableBytes int64 // active and frozen memtables
}

// DiskBytes returns every byte written to disk: log, tables and manifest.
func (s Stats) DiskBytes() int64 {
	return s.WALBytes + s.FlushBytes + s.CompactionBytesWritten + s.ManifestBytes
}

// WriteAmplification is bytes written to disk divided by user bytes written.
func (s Stats) WriteAmplification() float64 {
	if s.UserBytes == 0 {
		return 0
	}
	return float64(s.DiskBytes()) / float64(s.UserBytes)
}

// TableBytes returns the total size of all live tables.
func (s Stats) TableBytes() int64 {
	var n int64
	for _, l := range s.Levels {
		n += l.Bytes
	}
	return n
}

// Stats returns the current counters and level sizes.
func (db *DB) Stats() Stats {
	c := &db.stats
	s := Stats{
		UserBytes: c.userBytes.Load(), WALBytes: c.walBytes.Load(), FlushBytes: c.flushBytes.Load(),
		CompactionBytesWritten: c.compactionBytesWritten.Load(), CompactionBytesRead: c.compactionBytesRead.Load(),
		ManifestBytes: c.manifestBytes.Load(),
		Flushes:       c.flushes.Load(), Compactions: c.compactions.Load(), WriteGroups: c.writeGroups.Load(),
		StallDelays: c.stallDelays.Load(), StallStops: c.stallStops.Load(),
		TombstonesDropped: c.tombstonesDropped.Load(), VersionsDropped: c.versionsDropped.Load(),
		Gets: c.gets.Load(), FilesProbed: c.filesProbed.Load(), BloomSkips: c.bloomSkips.Load(), BlocksRead: c.blocksRead.Load(),
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.vs.current != nil {
		for level, files := range db.vs.current.levels {
			s.Levels[level].Files = len(files)
			s.Levels[level].Bytes = int64(db.vs.current.levelBytes(level))
		}
	}
	s.MemtableBytes = db.mem.ApproximateSize()
	for _, imm := range db.imms {
		s.MemtableBytes += imm.mem.ApproximateSize()
	}
	return s
}
