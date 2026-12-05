package engine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"baseDB/internal/btree"
)

// filled returns a database with n keys, applied as replicated entries so
// that LastAppliedIndex is set (entry 2, 4, ...), and its contents.
func filled(t *testing.T, dir string, n int, opts Options) (*DB, map[string]string) {
	t.Helper()
	db := mustOpen(t, dir, opts)
	want := map[string]string{}
	base := uint64(0)
	for i := 0; i < n; i += 10 {
		var ops []btree.Op
		for j := i; j < i+10 && j < n; j++ {
			k, v := fmt.Sprintf("key%05d", j), fmt.Sprintf("value-%d-%s", j, bytes.Repeat([]byte{'x'}, j%300))
			ops = append(ops, putOp(k, v))
			want[k] = v
		}
		c, err := db.tree.BuildChange(ops, base)
		must(t, err)
		base += 2
		must(t, db.ApplyReplicated(base, c))
	}
	return db, want
}

func sameContents(t *testing.T, db *DB, want map[string]string, when string) {
	t.Helper()
	got := map[string]string{}
	it := db.Scan(nil, nil)
	for it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Err(); err != nil {
		t.Fatalf("%s: scan: %v", when, err)
	}
	if len(got) != len(want) {
		t.Fatalf("%s: %d keys, want %d", when, len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s: %s = %q, want %q", when, k, got[k], v)
		}
	}
	must(t, db.Verify())
}

var bigPool = Options{NoSync: true, PoolFrames: 256}

// TestSnapshotRoundTrip: a snapshot of one database restored into another
// gives the same data and the same LastAppliedIndex, and the restored
// database keeps working (writes, a clean reopen).
func TestSnapshotRoundTrip(t *testing.T) {
	a, want := filled(t, t.TempDir(), 600, bigPool)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	idx, err := a.WriteSnapshot(snap)
	must(t, err)
	if idx != a.LastAppliedIndex() || idx == 0 {
		t.Fatalf("snapshot of entry %d, the database is at %d", idx, a.LastAppliedIndex())
	}

	dir := t.TempDir()
	b, _ := filled(t, dir, 50, bigPool) // some other data, replaced by the restore
	f, err := os.Open(snap)
	must(t, err)
	must(t, b.Restore(f))
	f.Close()
	if b.LastAppliedIndex() != idx {
		t.Fatalf("restored LastAppliedIndex %d, want %d", b.LastAppliedIndex(), idx)
	}
	sameContents(t, b, want, "after the restore")

	must(t, b.Put([]byte("new"), []byte("after")))
	want["new"] = "after"
	must(t, b.Close())
	b = mustOpen(t, dir, bigPool)
	defer b.Close()
	sameContents(t, b, want, "after a clean reopen")
	for _, name := range []string{restoreMarkerName, restoreDataName, restoreLogName} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			t.Fatalf("%s left behind", name)
		}
	}
}

// TestWritesAfterRestoreSurviveACrash: the snapshot's pages carry the LSNs
// of a database with a long log; the restored one starts a new log at 1.
// Its writes after the restore must survive a crash, which needs the page
// LSNs reset (redo skips a record whose LSN is not above the page's).
func TestWritesAfterRestoreSurviveACrash(t *testing.T) {
	opts := bigPool
	opts.CheckpointBytes = 64 << 20 // a long log: high LSNs in a's pages
	a, want := filled(t, t.TempDir(), 3000, opts)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	_, err := a.WriteSnapshot(snap)
	must(t, err)

	dir := t.TempDir()
	b := mustOpen(t, dir, bigPool)
	f, err := os.Open(snap)
	must(t, err)
	must(t, b.Restore(f))
	f.Close()
	for i := 0; i < 3000; i += 7 { // overwrite keys all over the tree
		k, v := fmt.Sprintf("key%05d", i), fmt.Sprintf("rewritten-%d", i)
		must(t, b.Put([]byte(k), []byte(v)))
		want[k] = v
	}
	b.crash()

	b = mustOpen(t, dir, bigPool)
	defer b.Close()
	sameContents(t, b, want, "after a crash following the restore")
}

// TestRestoreFinishesAfterACrash: a crash after the marker (the point of no
// return) and before the files are moved: the next Open finishes the
// restore.
func TestRestoreFinishesAfterACrash(t *testing.T) {
	a, want := filled(t, t.TempDir(), 400, bigPool)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	idx, err := a.WriteSnapshot(snap)
	must(t, err)

	dir := t.TempDir()
	b, _ := filled(t, dir, 30, bigPool)
	f, err := os.Open(snap)
	must(t, err)
	meta, err := stageData(filepath.Join(dir, restoreDataName), f)
	f.Close()
	must(t, err)
	b.mu.Lock()
	must(t, b.stageRestoreLocked(meta))
	b.mu.Unlock()
	b.crash() // before swapIn

	b = mustOpen(t, dir, bigPool)
	defer b.Close()
	if b.LastAppliedIndex() != idx {
		t.Fatalf("LastAppliedIndex %d after finishing the restore, want %d", b.LastAppliedIndex(), idx)
	}
	sameContents(t, b, want, "after Open finished the restore")
}

// TestRestoreCrashBeforeTheMarker: a crash while the data file is staged,
// before the marker: the old database is kept, the staged file removed.
func TestRestoreCrashBeforeTheMarker(t *testing.T) {
	a, _ := filled(t, t.TempDir(), 400, bigPool)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	_, err := a.WriteSnapshot(snap)
	must(t, err)

	dir := t.TempDir()
	b, old := filled(t, dir, 30, bigPool)
	f, err := os.Open(snap)
	must(t, err)
	_, err = stageData(filepath.Join(dir, restoreDataName), f)
	f.Close()
	must(t, err)
	b.crash()

	b = mustOpen(t, dir, bigPool)
	defer b.Close()
	sameContents(t, b, old, "after a crash before the marker")
	if _, err := os.Stat(filepath.Join(dir, restoreDataName)); err == nil {
		t.Fatal("the staged data file was not removed")
	}
}

// TestDamagedSnapshotIsRefused: one flipped byte, and nothing is replaced.
func TestDamagedSnapshotIsRefused(t *testing.T) {
	a, _ := filled(t, t.TempDir(), 300, bigPool)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	_, err := a.WriteSnapshot(snap)
	must(t, err)
	data, err := os.ReadFile(snap)
	must(t, err)
	data[3*4096+100] ^= 0xff

	b, old := filled(t, t.TempDir(), 30, bigPool)
	defer b.Close()
	if err := b.Restore(bytes.NewReader(data)); err == nil {
		t.Fatal("a damaged snapshot was restored")
	}
	sameContents(t, b, old, "after refusing a damaged snapshot")
}

// TestIteratorAcrossARestore: an iterator started before a restore fails
// with ErrRestored instead of reading files that are gone.
func TestIteratorAcrossARestore(t *testing.T) {
	a, _ := filled(t, t.TempDir(), 300, bigPool)
	defer a.Close()
	snap := filepath.Join(t.TempDir(), "snap")
	_, err := a.WriteSnapshot(snap)
	must(t, err)

	b, _ := filled(t, t.TempDir(), 300, bigPool)
	defer b.Close()
	it := b.Scan(nil, nil)
	if !it.Next() {
		t.Fatal("empty scan")
	}
	f, err := os.Open(snap)
	must(t, err)
	must(t, b.Restore(f))
	f.Close()
	for it.Next() {
	}
	if !errors.Is(it.Err(), ErrRestored) {
		t.Fatalf("iterator across a restore: %v, want ErrRestored", it.Err())
	}
}
