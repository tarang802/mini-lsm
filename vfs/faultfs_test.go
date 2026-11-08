package vfs

import (
	"bytes"
	"errors"
	"io"
	iofs "io/fs"
	"testing"
)

func write(t *testing.T, fs FS, name, data string, sync bool) {
	t.Helper()
	f, err := fs.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if sync {
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()
}

func contents(t *testing.T, fs FS, name string) (string, bool) {
	t.Helper()
	f, err := fs.Open(name)
	if errors.Is(err, iofs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return string(b), true
}

func TestRebootDropsUnsyncedData(t *testing.T) {
	fs := NewFaultFS()
	write(t, fs, "a", "synced", true)
	if err := fs.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	g, _ := fs.Create("b")
	g.Write([]byte("never synced"))

	after := fs.Reboot(false)
	if got, ok := contents(t, after, "a"); !ok || got != "synced" {
		t.Fatalf("a = %q, %v", got, ok)
	}
	if _, ok := contents(t, after, "b"); ok {
		t.Fatal("b survived without a directory sync")
	}

	kept := fs.Reboot(true)
	if got, _ := contents(t, kept, "b"); got != "never synced" {
		t.Fatalf("keepUnsynced lost b: %q", got)
	}
}

func TestSyncedFileNeedsDirectorySync(t *testing.T) {
	fs := NewFaultFS()
	write(t, fs, "a", "data", true)
	if _, ok := contents(t, fs.Reboot(false), "a"); ok {
		t.Fatal("file name survived without SyncDir")
	}
	fs.SyncDir(".")
	if _, ok := contents(t, fs.Reboot(false), "a"); !ok {
		t.Fatal("file lost after SyncDir")
	}
}

func TestRenameIsDurableOnlyAfterDirectorySync(t *testing.T) {
	fs := NewFaultFS()
	write(t, fs, "CURRENT", "old", true)
	write(t, fs, "tmp", "new", true)
	fs.SyncDir(".")
	if err := fs.Rename("tmp", "CURRENT"); err != nil {
		t.Fatal(err)
	}
	if got, _ := contents(t, fs.Reboot(false), "CURRENT"); got != "old" {
		t.Fatalf("rename survived without SyncDir: %q", got)
	}
	fs.SyncDir(".")
	after := fs.Reboot(false)
	if got, _ := contents(t, after, "CURRENT"); got != "new" {
		t.Fatalf("CURRENT = %q after SyncDir", got)
	}
	if _, ok := contents(t, after, "tmp"); ok {
		t.Fatal("tmp still present after rename")
	}
}

func TestRemoveIsUndoneWithoutDirectorySync(t *testing.T) {
	fs := NewFaultFS()
	write(t, fs, "a", "x", true)
	fs.SyncDir(".")
	fs.Remove("a")
	if _, ok := contents(t, fs.Reboot(false), "a"); !ok {
		t.Fatal("unsynced remove was durable")
	}
}

func TestCrashAtNthCallTearsWrite(t *testing.T) {
	fs := NewFaultFS()
	f, _ := fs.Create("log")
	fs.CrashAt(2, 3)
	if _, err := f.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	n, err := f.Write([]byte("second"))
	if !errors.Is(err, ErrCrashed) || n != 3 {
		t.Fatalf("write 2: n=%d err=%v", n, err)
	}
	if err := f.Sync(); !errors.Is(err, ErrCrashed) {
		t.Fatalf("sync after crash: %v", err)
	}
	if _, err := fs.Create("other"); !errors.Is(err, ErrCrashed) {
		t.Fatalf("create after crash: %v", err)
	}
	if fs.Ops() != 2 {
		t.Fatalf("ops = %d", fs.Ops())
	}
	got, _ := contents(t, fs.Reboot(true), "log")
	if got != "firstsec" {
		t.Fatalf("torn contents %q", got)
	}
}

func TestCrashAtSyncLeavesDataUnsynced(t *testing.T) {
	fs := NewFaultFS()
	write(t, fs, "a", "", false)
	fs.SyncDir(".")
	g, _ := fs.Create("b")
	fs.SyncDir(".")
	fs.CrashAt(fs.Ops()+2, 0)
	g.Write([]byte("data"))
	if err := g.Sync(); !errors.Is(err, ErrCrashed) {
		t.Fatalf("sync: %v", err)
	}
	if got, _ := contents(t, fs.Reboot(false), "b"); got != "" {
		t.Fatalf("crashed sync persisted %q", got)
	}
}

func TestDiskFull(t *testing.T) {
	fs := NewFaultFS()
	fs.SetDiskLimit(10)
	f, _ := fs.Create("a")
	if _, err := f.Write(bytes.Repeat([]byte("x"), 8)); err != nil {
		t.Fatal(err)
	}
	n, err := f.Write([]byte("yyyy"))
	if !errors.Is(err, ErrDiskFull) || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	fs.SetDiskLimit(0)
	if _, err := f.Write([]byte("z")); err != nil {
		t.Fatal(err)
	}
}

func TestListAndMissingFiles(t *testing.T) {
	fs := NewFaultFS()
	if err := fs.MkdirAll("db/sub"); err != nil {
		t.Fatal(err)
	}
	write(t, fs, "db/b", "", false)
	write(t, fs, "db/a", "", false)
	write(t, fs, "db/sub/c", "", false)
	names, err := fs.List("db")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names[0] != "a" || names[1] != "b" {
		t.Fatalf("List = %v", names)
	}
	if _, err := fs.Open("db/missing"); !errors.Is(err, iofs.ErrNotExist) {
		t.Fatalf("open missing: %v", err)
	}
	if _, err := fs.Create("nodir/x"); !errors.Is(err, iofs.ErrNotExist) {
		t.Fatalf("create in missing dir: %v", err)
	}
}

func TestOSFSRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs := Default()
	name := dir + "/f"
	write(t, fs, name, "hello", true)
	if err := fs.SyncDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := fs.Truncate(name, 2); err != nil {
		t.Fatal(err)
	}
	if got, _ := contents(t, fs, name); got != "he" {
		t.Fatalf("got %q", got)
	}
	if err := fs.Rename(name, dir+"/g"); err != nil {
		t.Fatal(err)
	}
	names, _ := fs.List(dir)
	if len(names) != 1 || names[0] != "g" {
		t.Fatalf("List = %v", names)
	}
}
