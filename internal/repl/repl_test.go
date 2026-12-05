package repl

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"baseDB/internal/engine"
	"baseDB/internal/page"
)

// A cluster of in-memory nodes: each has its own directory, database and
// raft files; they talk through raft's in-memory transport.
type cluster struct {
	t     *testing.T
	peers map[string]string
	nodes []*tnode
	tweak func(*Config) // per-test raft settings (snapshots)
}

type tnode struct {
	id, dir string
	join    bool // started with Config.Join: waits for AddNode
	db      *engine.DB
	node    *Node
	trans   *raft.InmemTransport
}

func newCluster(t *testing.T, n int) *cluster { return newClusterWith(t, n, nil) }

func newClusterWith(t *testing.T, n int, tweak func(*Config)) *cluster {
	t.Helper()
	c := &cluster{t: t, peers: map[string]string{}, tweak: tweak}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.peers[id] = id
		c.nodes = append(c.nodes, &tnode{id: id, dir: t.TempDir()})
	}
	for _, tn := range c.nodes {
		c.start(tn)
	}
	t.Cleanup(func() {
		for _, tn := range c.nodes {
			c.stop(tn)
		}
	})
	return c
}

// start opens the node's database and joins it to the cluster, with a new
// in-memory transport connected both ways to every other running node.
func (c *cluster) start(tn *tnode) {
	c.t.Helper()
	db, err := engine.Open(tn.dir, engine.Options{NoSync: true})
	if err != nil {
		c.t.Fatal(err)
	}
	_, tn.trans = raft.NewInmemTransport(raft.ServerAddress(tn.id))
	for _, o := range c.nodes {
		if o != tn && o.trans != nil && o.node != nil {
			tn.trans.Connect(raft.ServerAddress(o.id), o.trans)
			o.trans.Connect(raft.ServerAddress(tn.id), tn.trans)
		}
	}
	cfg := Config{
		ID: tn.id, Addr: tn.id, Peers: c.peers, Dir: filepath.Join(tn.dir, "raft"),
		Transport: tn.trans, LogOutput: io.Discard, Fast: true, Join: tn.join,
	}
	if c.tweak != nil {
		c.tweak(&cfg)
	}
	node, err := Start(db, cfg)
	if err != nil {
		db.Close()
		c.t.Fatal(err)
	}
	tn.db, tn.node = db, node
}

// stop shuts the node down cleanly (raft first, then the database).
func (c *cluster) stop(tn *tnode) {
	if tn.node == nil {
		return
	}
	tn.node.Shutdown()
	tn.db.Close()
	for _, o := range c.nodes {
		if o != tn && o.trans != nil {
			o.trans.Disconnect(raft.ServerAddress(tn.id))
		}
	}
	tn.node, tn.db, tn.trans = nil, nil, nil
}

func (c *cluster) running() []*tnode {
	var out []*tnode
	for _, tn := range c.nodes {
		if tn.node != nil {
			out = append(out, tn)
		}
	}
	return out
}

// leader waits until one running node is the leader and returns it.
func (c *cluster) leader() *tnode {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []*tnode
		for _, tn := range c.running() {
			if tn.node.IsLeader() {
				leaders = append(leaders, tn)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

func (c *cluster) followers() []*tnode {
	l := c.leader()
	var out []*tnode
	for _, tn := range c.running() {
		if tn != l {
			out = append(out, tn)
		}
	}
	return out
}

// caughtUp waits until every running node has applied what the leader has.
func (c *cluster) caughtUp() {
	c.t.Helper()
	want := c.leader().db.LastAppliedIndex()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, tn := range c.running() {
			if tn.db.LastAppliedIndex() < want {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, tn := range c.running() {
		c.t.Logf("%s applied %d", tn.id, tn.db.LastAppliedIndex())
	}
	c.t.Fatalf("nodes did not catch up with entry %d", want)
}

// pagesIdentical checkpoints every running node and compares their data
// files page by page. Each node numbers its own log, so a page's LSN (and
// the checksum, which covers it) may differ; every other byte, header
// fields, slots, cells and the meta page with LastAppliedIndex included,
// must be the same.
func (c *cluster) pagesIdentical() {
	c.t.Helper()
	var ref []byte
	var refID string
	for _, tn := range c.running() {
		if err := tn.db.Checkpoint(); err != nil {
			c.t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(tn.dir, engine.DataFileName))
		if err != nil {
			c.t.Fatal(err)
		}
		for off := 0; off+page.PageSize <= len(b); off += page.PageSize {
			clear(b[off+8 : off+16])  // LSN
			clear(b[off+24 : off+28]) // CRC32C
		}
		if ref == nil {
			ref, refID = b, tn.id
			continue
		}
		if len(b) != len(ref) {
			c.t.Fatalf("%s has %d pages, %s has %d", tn.id, len(b)/page.PageSize, refID, len(ref)/page.PageSize)
		}
		for off := 0; off < len(b); off += page.PageSize {
			if !bytes.Equal(b[off:off+page.PageSize], ref[off:off+page.PageSize]) {
				c.t.Fatalf("page %d differs between %s and %s", off/page.PageSize, refID, tn.id)
			}
		}
	}
	if len(ref) < 2*page.PageSize {
		c.t.Fatal("compared no data pages")
	}
}

// load writes from many goroutines through the leader (so group commit
// batches several transactions per entry): puts with small and big values
// (splits) and deletes (emptied leaves are freed). It returns the expected
// contents.
func load(t *testing.T, db *engine.DB, writers, ops int, seed int64) map[string][]byte {
	t.Helper()
	var mu sync.Mutex
	want := map[string][]byte{}
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(w)))
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("w%d-%04d", w, rng.Intn(ops))
				if rng.Intn(4) == 0 {
					if _, err := db.Delete([]byte(k)); err != nil {
						errs <- err
						return
					}
					mu.Lock()
					delete(want, k)
					mu.Unlock()
					continue
				}
				v := bytes.Repeat([]byte{byte('a' + rng.Intn(26))}, []int{10, 300, 1000}[rng.Intn(3)])
				if err := db.Put([]byte(k), v); err != nil {
					errs <- err
					return
				}
				mu.Lock()
				want[k] = v
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	return want
}

func checkContents(t *testing.T, tn *tnode, want map[string][]byte) {
	t.Helper()
	n := 0
	it := tn.db.Scan(nil, nil)
	for it.Next() {
		n++
		if v, ok := want[string(it.Key())]; !ok || !bytes.Equal(v, it.Value()) {
			t.Fatalf("%s: key %q has the wrong value or should not exist", tn.id, it.Key())
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != len(want) {
		t.Fatalf("%s has %d keys, want %d", tn.id, n, len(want))
	}
	if err := tn.db.Verify(); err != nil {
		t.Fatalf("%s: %v", tn.id, err)
	}
}

// TestReplicasAreIdentical is the key test: after a concurrent load through
// the leader, every node has the same data, page for page.
func TestReplicasAreIdentical(t *testing.T) {
	c := newCluster(t, 3)
	want := load(t, c.leader().db, 8, 300, 1)
	c.caughtUp()
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()
	st, err := c.leader().db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Commits.Commits <= st.Commits.Batches {
		t.Logf("note: no batch held more than one transaction (%d commits, %d batches)", st.Commits.Commits, st.Commits.Batches)
	}
	t.Logf("%d keys; %d commits in %d replicated entries; applied index %d",
		len(want), st.Commits.Commits, st.Commits.Batches, c.leader().db.LastAppliedIndex())
}

// TestFollowersRefuseWrites: a follower serves reads, and a write fails at
// once with ErrReadOnly, naming the leader.
func TestFollowersRefuseWrites(t *testing.T) {
	c := newCluster(t, 3)
	if err := c.leader().db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	c.caughtUp()
	for _, f := range c.followers() {
		if v, ok, err := f.db.Get([]byte("k")); err != nil || !ok || string(v) != "v" {
			t.Fatalf("%s: get = %q, %v, %v", f.id, v, ok, err)
		}
		err := f.db.Put([]byte("k"), []byte("x"))
		if !errors.Is(err, engine.ErrReadOnly) {
			t.Fatalf("%s: put on a follower = %v, want ErrReadOnly", f.id, err)
		}
		tx, err := f.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Delete([]byte("k")); !errors.Is(err, engine.ErrReadOnly) {
			t.Fatalf("%s: delete in a transaction on a follower = %v", f.id, err)
		}
		tx.Rollback()
	}
}

// TestLeaderFailover: the leader stops; the others elect a new leader and
// keep accepting writes; the old leader comes back as a follower, catches
// up from the log, and ends up identical.
func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 3)
	want := load(t, c.leader().db, 4, 100, 2)
	c.caughtUp()

	old := c.leader()
	c.stop(old)
	nl := c.leader()
	if nl == old {
		t.Fatal("the stopped node is still the leader")
	}
	more := load(t, nl.db, 4, 100, 3)
	for k, v := range more {
		want[k] = v
	}
	// load's model only knows its own keys: recompute deletes from the new leader.
	want = contents(t, nl)

	c.start(old)
	c.caughtUp()
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()
}

// TestRestartAppliesNothingTwice: a follower restarts; raft gives it the
// log again, and the entries it applied before (LastAppliedIndex, durable
// in its own WAL) are skipped, not applied twice.
func TestRestartAppliesNothingTwice(t *testing.T) {
	c := newCluster(t, 3)
	load(t, c.leader().db, 4, 150, 4)
	c.caughtUp()
	f := c.followers()[0]
	before := f.db.LastAppliedIndex()
	c.stop(f)
	c.start(f)
	if got := f.db.LastAppliedIndex(); got != before {
		t.Fatalf("after a restart the follower is at entry %d, was %d", got, before)
	}
	load(t, c.leader().db, 4, 150, 5)
	c.caughtUp()
	want := contents(t, c.leader())
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()
}

func contents(t *testing.T, tn *tnode) map[string][]byte {
	t.Helper()
	m := map[string][]byte{}
	it := tn.db.Scan(nil, nil)
	for it.Next() {
		m[string(it.Key())] = bytes.Clone(it.Value())
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return m
}

// Phase 2 (week 12): snapshots, log truncation, catch-up, new nodes.

// smallLog: snapshot after 50 entries, keep 10 after a snapshot, check often.
func smallLog(c *Config) {
	c.SnapshotThreshold = 50
	c.TrailingLogs = 10
	c.SnapshotInterval = 50 * time.Millisecond
}

// waitFor polls cond for up to 15 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSnapshotsShortenTheLog: with a small threshold, every node snapshots
// on its own and drops its log up to the snapshot (keeping TrailingLogs);
// the data stays identical, also across a restart after a snapshot.
func TestSnapshotsShortenTheLog(t *testing.T) {
	c := newClusterWith(t, 3, smallLog)
	load(t, c.leader().db, 4, 150, 6)
	c.caughtUp()
	for _, tn := range c.running() {
		tn := tn
		waitFor(t, tn.id+" to snapshot and drop old entries", func() bool { return tn.node.FirstIndex() > 1 })
	}
	f := c.followers()[0]
	c.stop(f)
	c.start(f) // restarts on its own snapshot (not restored again) and its log
	load(t, c.leader().db, 4, 100, 7)
	c.caughtUp()
	want := contents(t, c.leader())
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()
}

// TestLaggingFollowerGetsASnapshot: a follower is down while the cluster
// writes far more than the leader keeps in its log; when it comes back,
// the leader sends its snapshot (the follower's database is replaced with
// engine.DB.Restore), then the entries after it.
func TestLaggingFollowerGetsASnapshot(t *testing.T) {
	c := newClusterWith(t, 3, smallLog)
	load(t, c.leader().db, 2, 30, 8)
	c.caughtUp()
	f := c.followers()[0]
	c.stop(f)

	l := c.leader()
	load(t, l.db, 4, 200, 9)
	if err := l.node.TakeSnapshot(); err != nil {
		t.Fatal(err)
	}
	stopped := f
	waitFor(t, "the leader to drop the entries the stopped follower needs", func() bool {
		return c.leader().node.FirstIndex() > 100
	})

	c.start(stopped)
	c.caughtUp()
	if s := stopped.node.r.Stats()["last_snapshot_index"]; s == "0" {
		t.Fatal("the follower caught up without receiving a snapshot")
	}
	want := contents(t, c.leader())
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()
}

// TestNewNodeJoins: a fourth, empty node starts with Join and the leader
// adds it: it gets a snapshot and the log and ends up identical; then it
// is removed again.
func TestNewNodeJoins(t *testing.T) {
	c := newClusterWith(t, 3, smallLog)
	load(t, c.leader().db, 4, 150, 10)
	if err := c.leader().node.TakeSnapshot(); err != nil {
		t.Fatal(err)
	}

	n4 := &tnode{id: "n4", dir: t.TempDir(), join: true}
	c.nodes = append(c.nodes, n4)
	c.start(n4)
	if n4.node.IsLeader() {
		t.Fatal("a joining node made itself leader")
	}
	if err := c.leader().node.AddNode("n4", "n4"); err != nil {
		t.Fatal(err)
	}
	c.caughtUp()
	if got := c.leader().node.Servers(); len(got) != 4 {
		t.Fatalf("cluster after AddNode: %v", got)
	}
	want := contents(t, c.leader())
	for _, tn := range c.running() {
		checkContents(t, tn, want)
	}
	c.pagesIdentical()

	// The new node takes part in commits: with it, the cluster has 4 voters.
	load(t, c.leader().db, 2, 50, 11)
	c.caughtUp()
	c.pagesIdentical()

	if err := c.leader().node.RemoveNode("n4"); err != nil {
		t.Fatal(err)
	}
	if got := c.leader().node.Servers(); len(got) != 3 {
		t.Fatalf("cluster after RemoveNode: %v", got)
	}
}
