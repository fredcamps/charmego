// Package fsutil holds file system helpers shared by the storage packages.
package fsutil

import (
	"os"
	"path/filepath"
)

// WriteFileAtomic replaces path with data so that path always holds either
// its old or its new contents, even across a crash: data is written to a
// temporary file in the same directory, synced, renamed over path, and the
// directory is synced. The file gets permissions 0600.
//
// Errors:
//   - Any I/O error; path is then unchanged and the temporary file removed.
func WriteFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return SyncDir(dir)
}

// SyncDir flushes the directory entries of dir to disk, making renames and
// removals in it durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// RemoveTemp deletes the leftover temporary files of WriteFileAtomic for
// path, from writes interrupted by a crash.
func RemoveTemp(path string) {
	leftovers, _ := filepath.Glob(path + ".tmp-*")
	for _, leftover := range leftovers {
		_ = os.Remove(leftover)
	}
}
