package lsm

// Snapshot is a consistent, read-only view of the database at the moment it
// was taken. While a snapshot is held, compaction keeps every version it can
// see. Release it when done.
type Snapshot struct {
	db  *DB
	seq uint64
}

// Snapshot returns a view of the database as of now.
func (db *DB) Snapshot() *Snapshot {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := &Snapshot{db: db, seq: db.lastSeq.Load()}
	db.snapshots[s] = struct{}{}
	return s
}

// Get returns the value key had when the snapshot was taken.
func (s *Snapshot) Get(key []byte) ([]byte, error) { return s.db.get(key, s.seq) }

// NewIterator returns an iterator over [lower, upper) as of the snapshot.
func (s *Snapshot) NewIterator(lower, upper []byte) *Iterator {
	return s.db.newIterator(lower, upper, s.seq)
}

// Release lets compaction discard versions only this snapshot could see.
func (s *Snapshot) Release() {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	delete(s.db.snapshots, s)
}
