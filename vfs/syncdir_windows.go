//go:build windows

package vfs

// syncDir is a no-op on Windows. Go cannot open a directory handle with write
// access there, so there is no portable way to flush a directory. NTFS journals
// the metadata change and commits it on its own schedule; the crash tests run
// against FaultFS, which does model directory sync. See
// docs/adr/0003-directory-sync.md.
func syncDir(string) error { return nil }
