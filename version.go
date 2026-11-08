package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/tarang802/mini-lsm/internal/base"
	"github.com/tarang802/mini-lsm/internal/manifest"
	"github.com/tarang802/mini-lsm/internal/sstable"
	"github.com/tarang802/mini-lsm/vfs"
)

const numLevels = 7

// fileMeta describes one table. A fileMeta is shared by every version that
// contains the table.
type fileMeta struct {
	num, size               uint64
	smallest, largest       []byte // internal keys
	smallestSeq, largestSeq uint64

	// refs counts the live versions that contain this table. When it drops
	// to zero the table is no longer reachable and its file is deleted.
	// Guarded by DB.mu.
	refs int

	once    sync.Once
	reader  *sstable.Reader
	openErr error
}

func newFileMeta(e manifest.FileEntry) *fileMeta {
	return &fileMeta{
		num: e.Num, size: e.Size,
		smallest: e.Smallest, largest: e.Largest,
		smallestSeq: e.SmallestSeq, largestSeq: e.LargestSeq,
	}
}

func (f *fileMeta) entry(level int) manifest.FileEntry {
	return manifest.FileEntry{
		Level: level, Num: f.num, Size: f.size,
		Smallest: f.smallest, Largest: f.largest,
		SmallestSeq: f.smallestSeq, LargestSeq: f.largestSeq,
	}
}

func (f *fileMeta) containsUser(ukey []byte) bool {
	return bytes.Compare(ukey, base.UserKey(f.smallest)) >= 0 && bytes.Compare(ukey, base.UserKey(f.largest)) <= 0
}

func (f *fileMeta) overlapsUser(lo, hi []byte) bool {
	return bytes.Compare(base.UserKey(f.largest), lo) >= 0 && bytes.Compare(base.UserKey(f.smallest), hi) <= 0
}

// version is an immutable snapshot of the tables at each level. Level 0 is
// ordered newest first (by largest sequence number); every other level is
// ordered by key and its tables do not overlap.
type version struct {
	levels [numLevels][]*fileMeta
	refs   int // guarded by DB.mu
}

func (v *version) overlapping(level int, lo, hi []byte) []*fileMeta {
	var out []*fileMeta
	for _, f := range v.levels[level] {
		if f.overlapsUser(lo, hi) {
			out = append(out, f)
		}
	}
	return out
}

func (v *version) levelBytes(level int) uint64 {
	var n uint64
	for _, f := range v.levels[level] {
		n += f.size
	}
	return n
}

func (v *version) numFiles() int {
	n := 0
	for _, l := range v.levels {
		n += len(l)
	}
	return n
}

// versionSet owns the current version and the manifest.
type versionSet struct {
	fs      vfs.FS
	dir     string
	stats   *counters
	maxSize int64

	current *version

	logNumber   uint64 // logs older than this have been flushed
	nextFile    uint64
	lastSeq     uint64
	manifestNum uint64
	manifest    *manifest.Writer

	compactPointer [numLevels][]byte // where the next leveled compaction starts

	obsolete []*fileMeta // tables whose refs reached zero, awaiting deletion
}

func newVersionSet(fs vfs.FS, dir string, stats *counters, maxSize int64) *versionSet {
	return &versionSet{fs: fs, dir: dir, stats: stats, maxSize: maxSize, nextFile: 1}
}

func (vs *versionSet) newFileNum() uint64 {
	n := vs.nextFile
	vs.nextFile++
	return n
}

func (vs *versionSet) ref(v *version) { v.refs++ }

func (vs *versionSet) unref(v *version) {
	v.refs--
	if v.refs > 0 {
		return
	}
	for _, l := range v.levels {
		for _, f := range l {
			f.refs--
			if f.refs == 0 {
				vs.obsolete = append(vs.obsolete, f)
			}
		}
	}
}

// install makes v the current version.
func (vs *versionSet) install(v *version) {
	for _, l := range v.levels {
		for _, f := range l {
			f.refs++
		}
	}
	old := vs.current
	vs.current = v
	vs.ref(v)
	if old != nil {
		vs.unref(old)
	}
}

// apply returns the version that results from applying e to base. It does
// not touch reference counts.
func (vs *versionSet) apply(b *version, e *manifest.Edit) (*version, error) {
	type key struct {
		level int
		num   uint64
	}
	deleted := map[key]bool{}
	for _, d := range e.Deleted {
		deleted[key{d.Level, d.Num}] = true
	}
	v := &version{}
	for level, files := range b.levels {
		for _, f := range files {
			if deleted[key{level, f.num}] {
				delete(deleted, key{level, f.num})
				continue
			}
			v.levels[level] = append(v.levels[level], f)
		}
	}
	if len(deleted) > 0 {
		return nil, fmt.Errorf("%w: manifest deletes a table that does not exist", base.ErrCorrupt)
	}
	for _, a := range e.Added {
		if a.Level >= numLevels {
			return nil, fmt.Errorf("%w: manifest adds a table at level %d", base.ErrCorrupt, a.Level)
		}
		v.levels[a.Level] = append(v.levels[a.Level], newFileMeta(a))
	}
	sortLevel0(v.levels[0])
	for level := 1; level < numLevels; level++ {
		files := v.levels[level]
		sort.Slice(files, func(i, j int) bool { return base.Compare(files[i].smallest, files[j].smallest) < 0 })
		for i := 1; i < len(files); i++ {
			if bytes.Compare(base.UserKey(files[i-1].largest), base.UserKey(files[i].smallest)) >= 0 {
				return nil, fmt.Errorf("%w: tables %d and %d overlap in level %d", base.ErrCorrupt, files[i-1].num, files[i].num, level)
			}
		}
	}
	return v, nil
}

func sortLevel0(files []*fileMeta) {
	sort.Slice(files, func(i, j int) bool {
		if files[i].largestSeq != files[j].largestSeq {
			return files[i].largestSeq > files[j].largestSeq
		}
		return files[i].num > files[j].num
	})
}

// logAndApply appends e to the manifest, syncs it, and installs the result.
// A failure leaves the current version unchanged, but the manifest may now
// end in a partial record, so the caller must stop making further edits.
func (vs *versionSet) logAndApply(e *manifest.Edit) error {
	e.SetNextFile(vs.nextFile)
	e.SetLastSeq(vs.lastSeq)
	v, err := vs.apply(vs.current, e)
	if err != nil {
		return err
	}
	n, err := vs.manifest.Append(e)
	vs.stats.manifestBytes.Add(int64(n))
	if err != nil {
		return err
	}
	if e.HasLogNumber {
		vs.logNumber = e.LogNumber
	}
	vs.install(v)
	if vs.manifest.Size() > vs.maxSize {
		return vs.createManifest()
	}
	return nil
}

// createManifest writes a new manifest holding a snapshot of the current
// version and points CURRENT at it: write a temporary file, sync it, rename
// it over CURRENT, and sync the directory so the rename is durable.
func (vs *versionSet) createManifest() error {
	num := vs.newFileNum()
	tmp := vs.newFileNum()
	name := filepath.Join(vs.dir, manifestBase(num))
	f, err := vs.fs.Create(name)
	if err != nil {
		return err
	}
	w := manifest.NewWriter(f)
	snap := &manifest.Edit{}
	snap.SetLogNumber(vs.logNumber)
	snap.SetNextFile(vs.nextFile)
	snap.SetLastSeq(vs.lastSeq)
	for level, files := range vs.current.levels {
		for _, fm := range files {
			snap.Added = append(snap.Added, fm.entry(level))
		}
	}
	n, err := w.Append(snap)
	vs.stats.manifestBytes.Add(int64(n))
	if err == nil {
		err = vs.fs.SyncDir(vs.dir)
	}
	if err == nil {
		err = vs.setCurrent(tmp, num)
	}
	if err != nil {
		w.Close()
		return err
	}
	if vs.manifest != nil {
		vs.manifest.Close()
		vs.fs.Remove(filepath.Join(vs.dir, manifestBase(vs.manifestNum)))
	}
	vs.manifest, vs.manifestNum = w, num
	return nil
}

func (vs *versionSet) setCurrent(tmpNum, manifestNum uint64) error {
	tmp := tempName(vs.dir, tmpNum)
	f, err := vs.fs.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write([]byte(manifestBase(manifestNum) + "\n"))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = vs.fs.Rename(tmp, currentName(vs.dir))
	}
	if err == nil {
		err = vs.fs.SyncDir(vs.dir)
	}
	return err
}

// recover loads the version named by CURRENT. It reports false if the
// database does not exist yet.
func (vs *versionSet) recover() (bool, error) {
	cur, err := readFile(vs.fs, currentName(vs.dir))
	if errors.Is(err, iofs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	name, ok := strings.CutSuffix(string(cur), "\n")
	typ, num := parseName(name)
	if !ok || typ != typeManifest {
		return false, fmt.Errorf("%w: CURRENT holds %q", base.ErrCorrupt, cur)
	}
	data, err := readFile(vs.fs, filepath.Join(vs.dir, name))
	if err != nil {
		return false, fmt.Errorf("reading %s: %w", name, err)
	}
	edits, err := manifest.ReadEdits(data)
	if err != nil {
		return false, err
	}
	v := &version{}
	var haveLog, haveNext, haveSeq bool
	for _, e := range edits {
		if v, err = vs.apply(v, e); err != nil {
			return false, err
		}
		if e.HasLogNumber {
			vs.logNumber, haveLog = e.LogNumber, true
		}
		if e.HasNextFile {
			vs.nextFile, haveNext = e.NextFile, true
		}
		if e.HasLastSeq {
			vs.lastSeq, haveSeq = e.LastSeq, true
		}
	}
	if !haveLog || !haveNext || !haveSeq {
		return false, fmt.Errorf("%w: %s is missing required fields", base.ErrCorrupt, name)
	}
	vs.manifestNum = num
	vs.install(v)
	return true, nil
}

func readFile(fs vfs.FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}
