package vfs

import (
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path/filepath"
	"sort"
	"sync"
)

var (
	// ErrCrashed is returned by every operation once a simulated crash has
	// happened.
	ErrCrashed = errors.New("vfs: simulated crash")
	// ErrDiskFull is returned by a write that would exceed the disk limit.
	ErrDiskFull = errors.New("vfs: disk full")
)

// Op identifies the kind of call passed to a FaultFS hook.
type Op int

const (
	OpWrite Op = iota
	OpSync
)

// FaultFS is an in-memory FS that models what survives a crash.
//
// Each file keeps the bytes the process has written and, separately, the bytes
// that were last synced. The directory namespace is tracked the same way:
// creates, renames and removes reach the durable namespace only on SyncDir.
// Reboot builds the filesystem a restarted process would see.
//
// Faults: CrashAt fails the Nth write or sync call (optionally landing only a
// prefix of the failing write), CrashNow crashes immediately, and SetDiskLimit
// makes writes fail with ErrDiskFull once the total size reaches a limit.
type FaultFS struct {
	mu      sync.Mutex
	files   map[string]*inode // namespace as the running process sees it
	durable map[string]*inode // namespace as of the last SyncDir
	dirs    map[string]bool
	ops     int
	crashAt int
	tearAt  int
	limit   int64
	crashed bool
	hook    func(op Op, name string)
}

type inode struct {
	data   []byte
	synced []byte
}

// NewFaultFS returns an empty FaultFS.
func NewFaultFS() *FaultFS {
	return &FaultFS{
		files:   map[string]*inode{},
		durable: map[string]*inode{},
		dirs:    map[string]bool{".": true, string(filepath.Separator): true},
	}
}

// CrashAt arms a crash at the nth write or sync call since the FS was created
// (counting from 1). If the failing call is a write, its first tear bytes reach
// the file before the crash.
func (fs *FaultFS) CrashAt(n, tear int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.crashAt, fs.tearAt = n, tear
}

// CrashNow makes every later operation fail with ErrCrashed.
func (fs *FaultFS) CrashNow() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.crashed = true
}

// SetDiskLimit caps the total size of all files. Zero removes the cap.
func (fs *FaultFS) SetDiskLimit(bytes int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.limit = bytes
}

// SetHook installs a function called before every write and sync, outside
// the FS lock. Tests use it to block or slow down particular files.
func (fs *FaultFS) SetHook(h func(op Op, name string)) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.hook = h
}

// Ops returns the number of write and sync calls made so far.
func (fs *FaultFS) Ops() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.ops
}

// Crashed reports whether a simulated crash has happened.
func (fs *FaultFS) Crashed() bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.crashed
}

// Reboot returns the filesystem a process would find after restarting. With
// keepUnsynced false, only synced bytes and synced directory entries survive.
// With keepUnsynced true, everything written survives, including the torn
// prefix of a write that crashed. Faults are not carried over.
func (fs *FaultFS) Reboot(keepUnsynced bool) *FaultFS {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n := NewFaultFS()
	src := fs.durable
	if keepUnsynced {
		src = fs.files
	}
	for name, ino := range src {
		data := ino.synced
		if keepUnsynced {
			data = ino.data
		}
		c := &inode{data: clone(data), synced: clone(data)}
		n.files[name] = c
		n.durable[name] = c
	}
	for d := range fs.dirs {
		n.dirs[d] = true
	}
	return n
}

// ReadFile returns a copy of the named file's current contents.
func (fs *FaultFS) ReadFile(name string) ([]byte, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	ino, ok := fs.files[filepath.Clean(name)]
	if !ok {
		return nil, notExist("read", name)
	}
	return clone(ino.data), nil
}

// WriteFile replaces the named file's contents durably, bypassing faults.
// Tests use it to plant corruption.
func (fs *FaultFS) WriteFile(name string, data []byte) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	name = filepath.Clean(name)
	ino := &inode{data: clone(data), synced: clone(data)}
	fs.files[name] = ino
	fs.durable[name] = ino
}

func (fs *FaultFS) runHook(op Op, name string) {
	fs.mu.Lock()
	h := fs.hook
	fs.mu.Unlock()
	if h != nil {
		h(op, name)
	}
}

// step counts one write or sync call. It returns true if this call is the one
// armed to crash; the caller must then set fs.crashed.
func (fs *FaultFS) step() bool {
	fs.ops++
	return fs.crashAt > 0 && fs.ops == fs.crashAt
}

func (fs *FaultFS) usedLocked() int64 {
	var n int64
	for _, ino := range fs.files {
		n += int64(len(ino.data))
	}
	return n
}

func (fs *FaultFS) Create(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return nil, ErrCrashed
	}
	name = filepath.Clean(name)
	if !fs.dirs[filepath.Dir(name)] {
		return nil, notExist("create", name)
	}
	ino := &inode{}
	fs.files[name] = ino
	return &faultFile{fs: fs, ino: ino, name: name, writable: true}, nil
}

func (fs *FaultFS) Open(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return nil, ErrCrashed
	}
	name = filepath.Clean(name)
	ino, ok := fs.files[name]
	if !ok {
		return nil, notExist("open", name)
	}
	return &faultFile{fs: fs, ino: ino, name: name}, nil
}

func (fs *FaultFS) Truncate(name string, size int64) error {
	fs.runHook(OpWrite, name)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	ino, ok := fs.files[filepath.Clean(name)]
	if !ok {
		return notExist("truncate", name)
	}
	if fs.step() {
		fs.crashed = true
		return ErrCrashed
	}
	if size < int64(len(ino.data)) {
		ino.data = ino.data[:size]
	}
	ino.synced = clone(ino.data)
	return nil
}

func (fs *FaultFS) Remove(name string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	name = filepath.Clean(name)
	if _, ok := fs.files[name]; !ok {
		return notExist("remove", name)
	}
	delete(fs.files, name)
	return nil
}

func (fs *FaultFS) Rename(oldname, newname string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	oldname, newname = filepath.Clean(oldname), filepath.Clean(newname)
	ino, ok := fs.files[oldname]
	if !ok {
		return notExist("rename", oldname)
	}
	delete(fs.files, oldname)
	fs.files[newname] = ino
	return nil
}

func (fs *FaultFS) List(dir string) ([]string, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return nil, ErrCrashed
	}
	dir = filepath.Clean(dir)
	if !fs.dirs[dir] {
		return nil, notExist("list", dir)
	}
	var names []string
	for name := range fs.files {
		if filepath.Dir(name) == dir {
			names = append(names, filepath.Base(name))
		}
	}
	sort.Strings(names)
	return names, nil
}

func (fs *FaultFS) MkdirAll(dir string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	for d := filepath.Clean(dir); !fs.dirs[d]; d = filepath.Dir(d) {
		fs.dirs[d] = true
	}
	return nil
}

func (fs *FaultFS) SyncDir(dir string) error {
	fs.runHook(OpSync, dir)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	if fs.step() {
		fs.crashed = true
		return ErrCrashed
	}
	dir = filepath.Clean(dir)
	for name := range fs.durable {
		if filepath.Dir(name) == dir {
			delete(fs.durable, name)
		}
	}
	for name, ino := range fs.files {
		if filepath.Dir(name) == dir {
			fs.durable[name] = ino
		}
	}
	return nil
}

type faultFile struct {
	fs       *FaultFS
	ino      *inode
	name     string
	pos      int64
	writable bool
}

func (f *faultFile) Write(p []byte) (int, error) {
	fs := f.fs
	fs.runHook(OpWrite, f.name)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return 0, ErrCrashed
	}
	if !f.writable {
		return 0, fmt.Errorf("vfs: %s opened read-only", f.name)
	}
	if fs.step() {
		n := min(max(fs.tearAt, 0), len(p))
		f.ino.data = append(f.ino.data, p[:n]...)
		fs.crashed = true
		return n, ErrCrashed
	}
	if fs.limit > 0 {
		if free := fs.limit - fs.usedLocked(); int64(len(p)) > free {
			n := int(max(free, 0))
			f.ino.data = append(f.ino.data, p[:n]...)
			return n, ErrDiskFull
		}
	}
	f.ino.data = append(f.ino.data, p...)
	return len(p), nil
}

func (f *faultFile) Sync() error {
	fs := f.fs
	fs.runHook(OpSync, f.name)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.crashed {
		return ErrCrashed
	}
	if fs.step() {
		fs.crashed = true
		return ErrCrashed
	}
	f.ino.synced = clone(f.ino.data)
	return nil
}

func (f *faultFile) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	if off >= int64(len(f.ino.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *faultFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	return int64(len(f.ino.data)), nil
}

func (f *faultFile) Close() error { return nil }

func notExist(op, name string) error {
	return &iofs.PathError{Op: op, Path: name, Err: iofs.ErrNotExist}
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}
