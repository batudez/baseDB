package pager

import (
	"fmt"
	"io"
	"os"
	"runtime"
)

// Whole-file helpers for snapshots (week 12): writing a snapshot and staging
// a restored data file. They live here because every fsync of the engine
// does (see Pager.Sync).

// WriteFile creates path, lets fill write its contents, and makes them
// durable (fsync) before returning. On an error the file is removed.
func WriteFile(path string, fill func(w io.Writer) error) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("pager: create %s: %w", path, err)
	}
	err = fill(f)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(path)
		return fmt.Errorf("pager: write %s: %w", path, err)
	}
	return nil
}

// CopyFile copies src to dst durably.
func CopyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("pager: %w", err)
	}
	defer in.Close()
	return WriteFile(dst, func(w io.Writer) error {
		_, err := io.Copy(w, in)
		return err
	})
}

// SyncDir makes the renames and removals in dir durable (POSIX only: NTFS
// journals them and Windows cannot fsync a directory; see ReplaceLogFile).
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("pager: sync directory: %w", err)
	}
	return nil
}
