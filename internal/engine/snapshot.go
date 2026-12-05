package engine

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"baseDB/internal/page"
	"baseDB/internal/pager"
	"baseDB/internal/wal"
)

// Snapshots (week 12, docs/ARCHITECTURE.md §12).
//
// A snapshot is a copy of data.db right after a checkpoint: every page,
// and the meta page with LastAppliedIndex, the replicated entry it
// contains. With replication, raft takes one when its log grows long and
// then drops the log up to it; a node that is too far behind, or new, gets
// the snapshot instead of the dropped entries (Restore).
//
// Restore replaces a running database's files. It is crash-safe through a
// staging step and a roll-forward marker:
//
//  1. write the snapshot to restore.db, with every page's LSN set to 0
//  2. write restore.log: a fresh log (first LSN 24, as a new log) with only the new meta
//  3. write the RESTORE marker            ← the point of no return
//  4. rename restore.db → data.db, restore.log → wal.log, remove the marker
//  5. reopen the files in place
//
// Open runs step 4 whenever it finds the marker (finishRestore), so a crash
// after step 3 finishes the restore at the next start; a crash before it
// leaves the old files, and the staged ones are deleted.
//
// Why the LSNs are reset: a snapshot's pages carry the LSNs of the node
// that took it, which can be higher than this node's. Redo applies a
// record only if its LSN is above the page's (§4.3), so after a crash this
// node's own later records would be skipped. With pageLSN 0 and the new log
// starting at 24, every later record applies, and the first change to each
// page is logged as a full image (pageLSN < log start), which keeps torn
// pages repairable.

const (
	restoreMarkerName = "RESTORE"
	restoreDataName   = "restore.db"
	restoreLogName    = "restore.log"
)

// ErrRestored is what code still holding the old tree gets after a
// restore (for example an iterator between two batches): run it again.
var ErrRestored = errors.New("engine: the database was replaced by a snapshot")

// WriteSnapshot checkpoints the database and copies its data file to path
// (durably). It returns the LastAppliedIndex the copy contains. The DB is
// locked exclusively for the copy, so it is a consistent state.
func (db *DB) WriteSnapshot(path string) (uint64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	if err := db.checkpointLocked(); err != nil {
		return 0, err
	}
	if err := pager.CopyFile(filepath.Join(db.dir, DataFileName), path); err != nil {
		return 0, err
	}
	return db.lastApplied(), nil
}

// Restore replaces the database with a snapshot written by WriteSnapshot
// (read from r), crash-safely (see above). Readers wait while the files are
// swapped; an iterator started before gets ErrRestored.
func (db *DB) Restore(r io.Reader) error {
	// Stage the data file outside the lock: reading the snapshot can take a
	// while (it may come over the network).
	meta, err := stageData(filepath.Join(db.dir, restoreDataName), r)
	if err != nil {
		os.Remove(filepath.Join(db.dir, restoreDataName))
		return err
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		os.Remove(filepath.Join(db.dir, restoreDataName))
		return ErrClosed
	}
	if err := db.stageRestoreLocked(meta); err != nil {
		return err
	}
	return db.swapInLocked()
}

// stageRestoreLocked is steps 2 and 3: the fresh log and the marker.
func (db *DB) stageRestoreLocked(meta page.Meta) error {
	if err := wal.WriteFreshLog(filepath.Join(db.dir, restoreLogName), meta); err != nil {
		return err
	}
	if err := pager.WriteFile(filepath.Join(db.dir, restoreMarkerName), func(w io.Writer) error {
		_, err := io.WriteString(w, "restore.db and restore.log are complete: move them into place\n")
		return err
	}); err != nil {
		return err
	}
	return pager.SyncDir(db.dir)
}

// swapInLocked is steps 4 and 5: close the old files without writing
// anything (they are being replaced), move the new ones in, reopen.
func (db *DB) swapInLocked() error {
	db.tree.Retire(ErrRestored)
	db.log.Abandon()
	db.pg.Abandon()
	if err := finishRestore(db.dir); err != nil {
		db.closed = true
		return fmt.Errorf("engine: restore: %w (the next Open finishes it)", err)
	}
	log, pg, stats, err := openFiles(db.dir, db.opts)
	if err != nil {
		db.closed = true
		return fmt.Errorf("engine: reopen after restore: %w", err)
	}
	db.attach(log, pg, stats)
	return nil
}

// stageData writes the snapshot read from r to path with every page's LSN
// set to 0 (checksums updated), and returns the meta it holds. Each page
// is checked: a damaged snapshot is refused before anything is replaced.
func stageData(path string, r io.Reader) (page.Meta, error) {
	var meta page.Meta
	n := 0
	err := pager.WriteFile(path, func(w io.Writer) error {
		var p page.Page
		for ; ; n++ {
			if _, err := io.ReadFull(r, p.Data()); err != nil {
				if errors.Is(err, io.EOF) && n > 0 {
					return nil
				}
				return fmt.Errorf("snapshot page %d: %w", n, err)
			}
			if !p.IsZero() {
				if !p.VerifyChecksum() {
					return fmt.Errorf("snapshot page %d: checksum mismatch", n)
				}
				p.SetLSN(0)
				p.UpdateChecksum()
			}
			if n == 0 {
				var err error
				if meta, err = p.ReadMeta(); err != nil {
					return fmt.Errorf("snapshot: %w", err)
				}
			}
			if _, err := w.Write(p.Data()); err != nil {
				return err
			}
		}
	})
	if err != nil {
		return page.Meta{}, err
	}
	if int(meta.NextPageID) > n {
		return page.Meta{}, fmt.Errorf("snapshot has %d pages, its meta page says %d", n, meta.NextPageID)
	}
	return meta, nil
}

// finishRestore is step 4, also run by Open: with the marker, move the
// staged files into place (each rename is atomic and done at most once, so
// running it again after a crash is safe); without it, a restore never got
// to its point of no return, and what it staged is deleted.
func finishRestore(dir string) error {
	marker := filepath.Join(dir, restoreMarkerName)
	if _, err := os.Stat(marker); errors.Is(err, fs.ErrNotExist) {
		for _, name := range []string{restoreDataName, restoreLogName, restoreLogName + ".tmp"} {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		return nil
	} else if err != nil {
		return err
	}
	for _, mv := range [][2]string{{restoreDataName, DataFileName}, {restoreLogName, LogFileName}} {
		src := filepath.Join(dir, mv[0])
		if _, err := os.Stat(src); errors.Is(err, fs.ErrNotExist) {
			continue // moved before a crash
		}
		if err := os.Rename(src, filepath.Join(dir, mv[1])); err != nil {
			return err
		}
	}
	if err := pager.SyncDir(dir); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return err
	}
	return pager.SyncDir(dir)
}
