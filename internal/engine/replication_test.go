package engine

import (
	"errors"
	"testing"

	"baseDB/internal/btree"
)

func putOp(k, v string) btree.Op { return btree.Op{Key: []byte(k), Value: []byte(v)} }

// TestApplyReplicatedRules: the three cases of ApplyReplicated, on one
// database, without raft: apply on the right base; skip an index already
// applied; skip a change built on another state.
func TestApplyReplicatedRules(t *testing.T) {
	db := mustOpen(t, t.TempDir(), fast)
	defer db.Close()

	c1, err := db.tree.BuildChange([]btree.Op{putOp("a", "1"), putOp("b", "2")}, 0)
	must(t, err)
	if _, ok, _ := db.Get([]byte("a")); ok {
		t.Fatal("BuildChange changed the database")
	}
	must(t, db.ApplyReplicated(5, c1))
	if db.LastAppliedIndex() != 5 {
		t.Fatalf("LastAppliedIndex = %d, want 5", db.LastAppliedIndex())
	}
	if v, ok, _ := db.Get([]byte("b")); !ok || string(v) != "2" {
		t.Fatalf("b = %q, %v after applying", v, ok)
	}

	// The same entry again (a restarted node is given the log again): no-op.
	must(t, db.ApplyReplicated(5, c1))
	must(t, db.ApplyReplicated(3, c1))
	if db.LastAppliedIndex() != 5 {
		t.Fatal("applying an old entry moved LastAppliedIndex")
	}

	// A change built on entry 4 does not fit a node at entry 5.
	stale, err := db.tree.BuildChange([]btree.Op{putOp("a", "stale")}, 4)
	must(t, err)
	if err := db.ApplyReplicated(9, stale); !errors.Is(err, ErrStaleChange) {
		t.Fatalf("stale change: %v, want ErrStaleChange", err)
	}
	if v, _, _ := db.Get([]byte("a")); string(v) != "1" || db.LastAppliedIndex() != 5 {
		t.Fatalf("a stale change was applied: a = %q, entry %d", v, db.LastAppliedIndex())
	}

	// Built on 5: applies.
	c2, err := db.tree.BuildChange([]btree.Op{{Key: []byte("a"), Delete: true}}, 5)
	must(t, err)
	must(t, db.ApplyReplicated(10, c2))
	if _, ok, _ := db.Get([]byte("a")); ok || db.LastAppliedIndex() != 10 {
		t.Fatal("the second change was not applied")
	}
	must(t, db.Verify())
}

// TestAppliedIndexSurvivesACrash: an applied change and its index become
// durable together (one WAL transaction), so after a crash the node knows
// exactly which entries it has, and does not apply them again.
func TestAppliedIndexSurvivesACrash(t *testing.T) {
	dir := t.TempDir()
	opts := fast
	opts.PoolFrames = 256 // a batch of 20 keys pins more than fast's 16 frames
	db := mustOpen(t, dir, opts)
	base := uint64(0)
	for i := uint64(1); i <= 30; i++ {
		var ops []btree.Op
		for j := 0; j < 20; j++ {
			ops = append(ops, putOp(string(rune('a'+j))+string(rune('a'+int(i))), string(make([]byte, 300))))
		}
		c, err := db.tree.BuildChange(ops, base)
		must(t, err)
		must(t, db.ApplyReplicated(i*2, c)) // raft indexes have gaps (its own entries)
		base = i * 2
	}
	want := db.LastAppliedIndex()
	db.crash()

	db = mustOpen(t, dir, opts)
	defer db.Close()
	if got := db.LastAppliedIndex(); got != want {
		t.Fatalf("after a crash LastAppliedIndex = %d, want %d", got, want)
	}
	n := 0
	it := db.Scan(nil, nil)
	for it.Next() {
		n++
	}
	if n != 20*30 {
		t.Fatalf("%d keys after the crash, want %d", n, 20*30)
	}
	must(t, db.Verify())
}
