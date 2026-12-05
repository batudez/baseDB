// Package repl makes a baseDB database one node of a replicated cluster:
// hashicorp/raft replicates the database's changes, and every node applies
// the committed ones in the same order (docs/ARCHITECTURE.md, week 11).
//
// The leader builds each change (the page records of a batch of
// transactions) without applying it, raft commits it once a majority of
// nodes has it in its log, and then every node, the leader included,
// applies it with engine.DB.ApplyReplicated. Followers serve reads and
// refuse writes. If the leader fails, the others elect a new one.
//
// Snapshots (week 12): when the raft log grows past SnapshotThreshold
// entries, a node snapshots its database (a checkpointed copy of data.db,
// engine.DB.WriteSnapshot) and raft drops its log up to it, keeping the last
// TrailingLogs entries. A follower that is further behind, or a new node
// added with AddNode, receives the leader's snapshot (engine.DB.Restore) and
// then the entries after it.
package repl

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"baseDB/internal/engine"
	"baseDB/internal/page"
)

// Config describes this node and its cluster.
type Config struct {
	ID    string            // this node's ID, e.g. "n1"
	Addr  string            // raft address this node listens on, host:port
	Peers map[string]string // every node's ID → raft address, this one included; the same on every node
	Dir   string            // raft's own files (log, metadata): <database dir>/raft

	// Optional.
	Transport    raft.Transport // instead of TCP on Addr (tests: in-memory)
	LogOutput    io.Writer      // raft's log; default: errors only, to stderr
	ApplyTimeout time.Duration  // longest wait for a change to commit (default 10 s)
	Fast         bool           // short election and heartbeat timeouts (tests, one machine)

	// Join: this node starts empty and waits to be added by the leader
	// (AddNode) instead of bootstrapping the cluster from Peers.
	Join bool

	// Snapshots: take one when the log has SnapshotThreshold entries since
	// the last (checked every SnapshotInterval), and keep TrailingLogs
	// entries after it for followers that are a little behind.
	// Defaults: 8192, 30 s, 10240 (hashicorp/raft's, except the interval).
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64
}

// Node is a running replica.
type Node struct {
	cfg   Config
	db    *engine.DB
	r     *raft.Raft
	store *raftboltdb.BoltStore
	trans raft.Transport

	mu     sync.Mutex
	failed error // set when this node could not apply a committed change
}

// ParsePeers reads "n1=host:port,n2=host:port,...".
func ParsePeers(s string) (map[string]string, error) {
	peers := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("repl: peer %q is not id=host:port", part)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("repl: peer %q listed twice", id)
		}
		peers[id] = addr
	}
	if len(peers) == 0 {
		return nil, errors.New("repl: no peers")
	}
	return peers, nil
}

// Start joins db to the cluster. db must be open (and recovered) and must
// not have been written outside the cluster. The first start of a node
// bootstraps the cluster configuration from cfg.Peers; every node does it
// with the same peers, which is how hashicorp/raft forms a static cluster.
func Start(db *engine.DB, cfg Config) (*Node, error) {
	if cfg.ID == "" || cfg.Addr == "" {
		return nil, errors.New("repl: a node needs an ID and a raft address")
	}
	if !cfg.Join && cfg.Peers[cfg.ID] != cfg.Addr {
		return nil, fmt.Errorf("repl: this node (%s=%s) is not in the peer list", cfg.ID, cfg.Addr)
	}
	if cfg.ApplyTimeout == 0 {
		cfg.ApplyTimeout = 10 * time.Second
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 8192
	}
	if cfg.SnapshotInterval == 0 {
		cfg.SnapshotInterval = 30 * time.Second
	}
	if cfg.TrailingLogs == 0 {
		cfg.TrailingLogs = 10240
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("repl: %w", err)
	}
	logOut := cfg.LogOutput
	level := hclog.Warn
	if logOut == nil {
		logOut, level = os.Stderr, hclog.Error
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft " + cfg.ID, Level: level, Output: logOut})
	rc.SnapshotThreshold = cfg.SnapshotThreshold
	rc.SnapshotInterval = cfg.SnapshotInterval
	rc.TrailingLogs = cfg.TrailingLogs
	// The database is durable: at a start it already holds at least the
	// newest snapshot (restoreIfBehind makes sure), so raft must not
	// restore it again, only replay the entries after it.
	rc.NoSnapshotRestoreOnStart = true
	if cfg.Fast {
		rc.HeartbeatTimeout = 200 * time.Millisecond
		rc.ElectionTimeout = 200 * time.Millisecond
		rc.LeaderLeaseTimeout = 100 * time.Millisecond
		rc.CommitTimeout = 5 * time.Millisecond
	}

	store, err := raftboltdb.NewBoltStore(filepath.Join(cfg.Dir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("repl: raft log: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStore(cfg.Dir, 2, logOut)
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("repl: %w", err)
	}
	if err := restoreIfBehind(db, snaps); err != nil {
		store.Close()
		return nil, err
	}
	trans := cfg.Transport
	if trans == nil {
		adv, err := net.ResolveTCPAddr("tcp", cfg.Addr)
		if err != nil {
			store.Close()
			return nil, fmt.Errorf("repl: %w", err)
		}
		if trans, err = raft.NewTCPTransport(cfg.Addr, adv, 3, 10*time.Second, logOut); err != nil {
			store.Close()
			return nil, fmt.Errorf("repl: raft transport: %w", err)
		}
	}

	n := &Node{cfg: cfg, db: db, store: store, trans: trans}
	logs, err := raft.NewLogCache(512, store)
	if err != nil {
		n.closeFiles()
		return nil, fmt.Errorf("repl: %w", err)
	}
	n.r, err = raft.NewRaft(rc, &fsm{n: n}, logs, store, snaps, trans)
	if err != nil {
		n.closeFiles()
		return nil, fmt.Errorf("repl: %w", err)
	}
	has, err := raft.HasExistingState(store, store, snaps)
	if err != nil {
		n.Shutdown()
		return nil, fmt.Errorf("repl: %w", err)
	}
	if !has && !cfg.Join {
		var servers []raft.Server
		for id, addr := range cfg.Peers {
			servers = append(servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
		}
		sort.Slice(servers, func(i, j int) bool { return servers[i].ID < servers[j].ID })
		if err := n.r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil {
			n.Shutdown()
			return nil, fmt.Errorf("repl: bootstrap: %w", err)
		}
	}
	db.SetReplicator(n)
	return n, nil
}

// Shutdown stops raft and closes its files. The database stays open; close
// it after this.
func (n *Node) Shutdown() error {
	err := n.r.Shutdown().Error()
	n.closeFiles()
	return err
}

func (n *Node) closeFiles() {
	if c, ok := n.trans.(io.Closer); ok {
		c.Close()
	}
	n.store.Close()
}

// IsLeader reports whether this node is the leader now.
func (n *Node) IsLeader() bool { return n.r.State() == raft.Leader }

// Leader returns the leader's ID and raft address ("" if none is known).
func (n *Node) Leader() (id, addr string) {
	a, i := n.r.LeaderWithID()
	return string(i), string(a)
}

// AppliedIndex is raft's applied index on this node.
func (n *Node) AppliedIndex() uint64 { return n.r.AppliedIndex() }

// Writable implements engine.Replicator.
func (n *Node) Writable() error {
	n.mu.Lock()
	failed := n.failed
	n.mu.Unlock()
	if failed != nil {
		return fmt.Errorf("%w: %v", engine.ErrNotReplicated, failed)
	}
	if n.r.State() == raft.Leader {
		return nil
	}
	if id, addr := n.Leader(); id != "" {
		return fmt.Errorf("%w: write to the leader, %s (raft %s)", engine.ErrReadOnly, id, addr)
	}
	return fmt.Errorf("%w: no leader is elected right now", engine.ErrReadOnly)
}

// BeginWrite implements engine.Replicator: a new leader may still have
// entries of the previous term to apply; Barrier waits for them.
func (n *Node) BeginWrite() error {
	if err := n.Writable(); err != nil {
		return err
	}
	if n.r.AppliedIndex() < n.r.LastIndex() {
		if err := n.r.Barrier(n.cfg.ApplyTimeout).Error(); err != nil {
			return n.logError(err)
		}
	}
	return nil
}

// Propose implements engine.Replicator.
func (n *Node) Propose(change []byte) error {
	f := n.r.Apply(change, n.cfg.ApplyTimeout)
	if err := f.Error(); err != nil {
		return n.logError(err)
	}
	if err, ok := f.Response().(error); ok {
		return err
	}
	return nil
}

func (n *Node) logError(err error) error {
	if errors.Is(err, raft.ErrNotLeader) {
		return fmt.Errorf("%w: %v", engine.ErrReadOnly, err)
	}
	return fmt.Errorf("%w: %v (it may still be applied if the new leader commits it)", engine.ErrNotReplicated, err)
}

// Stats implements engine.Replicator: rows for the stats command.
func (n *Node) Stats() [][2]string {
	s := n.r.Stats()
	id, addr := n.Leader()
	role := strings.ToLower(n.r.State().String())
	switch {
	case n.IsLeader():
		role = "leader"
	case id != "":
		role += ", leader is " + id + " (raft " + addr + ")"
	}
	applied := n.db.LastAppliedIndex()
	commit := parseUint(s["commit_index"])
	lag := uint64(0)
	if commit > applied {
		lag = commit - applied
	}
	rows := [][2]string{
		{"replication", fmt.Sprintf("node %s, %s, term %s", n.cfg.ID, role, s["term"])},
		{"cluster", strings.Join(n.Servers(), ", ")},
		{"raft log", fmt.Sprintf("entries %d to %s, commit index %s", n.FirstIndex(), s["last_log_index"], s["commit_index"])},
		{"snapshot", fmt.Sprintf("last at entry %s", s["last_snapshot_index"])},
		{"applied here", fmt.Sprintf("entry %d, %d behind the commit index", applied, lag)},
	}
	if !n.IsLeader() {
		rows = append(rows, [2]string{"leader contact", s["last_contact"] + " ago"})
	}
	n.mu.Lock()
	if n.failed != nil {
		rows = append(rows, [2]string{"FAILED", n.failed.Error()})
	}
	n.mu.Unlock()
	return rows
}

// AddNode implements engine.Replicator: the leader adds a voting node; it
// gets a snapshot and the log, like a follower that was far behind.
func (n *Node) AddNode(id, addr string) error {
	if err := n.Writable(); err != nil {
		return err
	}
	if err := n.r.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, n.cfg.ApplyTimeout).Error(); err != nil {
		return fmt.Errorf("repl: add %s: %w", id, err)
	}
	return nil
}

// RemoveNode implements engine.Replicator (leader only).
func (n *Node) RemoveNode(id string) error {
	if err := n.Writable(); err != nil {
		return err
	}
	if err := n.r.RemoveServer(raft.ServerID(id), 0, n.cfg.ApplyTimeout).Error(); err != nil {
		return fmt.Errorf("repl: remove %s: %w", id, err)
	}
	return nil
}

// TakeSnapshot implements engine.Replicator: snapshot now and drop the log
// up to it (keeping TrailingLogs entries).
func (n *Node) TakeSnapshot() error {
	if err := n.r.Snapshot().Error(); err != nil {
		return fmt.Errorf("repl: snapshot: %w", err)
	}
	return nil
}

// Servers lists the cluster's members, from raft's configuration.
func (n *Node) Servers() []string {
	f := n.r.GetConfiguration()
	if f.Error() != nil {
		return nil
	}
	var out []string
	for _, s := range f.Configuration().Servers {
		name := string(s.ID)
		if s.Suffrage != raft.Voter {
			name += " (non-voter)"
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// FirstIndex is the oldest entry still in this node's raft log.
func (n *Node) FirstIndex() uint64 {
	i, _ := n.store.FirstIndex()
	return i
}

// restoreIfBehind: if raft saved a snapshot but the node stopped before
// the database was restored from it, restore it now (raft itself will not,
// see NoSnapshotRestoreOnStart).
func restoreIfBehind(db *engine.DB, snaps raft.SnapshotStore) error {
	list, err := snaps.List()
	if err != nil || len(list) == 0 {
		return err
	}
	_, rc, err := snaps.Open(list[0].ID)
	if err != nil {
		return fmt.Errorf("repl: open snapshot: %w", err)
	}
	var p page.Page
	_, err = io.ReadFull(rc, p.Data())
	rc.Close()
	if err != nil {
		return fmt.Errorf("repl: read snapshot: %w", err)
	}
	meta, err := p.ReadMeta()
	if err != nil {
		return fmt.Errorf("repl: snapshot: %w", err)
	}
	if db.LastAppliedIndex() >= meta.LastAppliedIndex {
		return nil
	}
	_, rc, err = snaps.Open(list[0].ID)
	if err != nil {
		return fmt.Errorf("repl: open snapshot: %w", err)
	}
	defer rc.Close()
	return db.Restore(rc)
}

func parseUint(s string) uint64 {
	var v uint64
	fmt.Sscan(s, &v)
	return v
}

// fsm is raft's state machine: the database.
type fsm struct{ n *Node }

// Apply applies a committed entry. Its result (nil or an error) is what the
// leader's Propose returns.
func (f *fsm) Apply(l *raft.Log) interface{} {
	if l.Type != raft.LogCommand {
		return nil
	}
	err := f.n.db.ApplyReplicated(l.Index, l.Data)
	if err != nil && !errors.Is(err, engine.ErrStaleChange) && !errors.Is(err, engine.ErrClosed) {
		// This node could not apply a committed change: its data is now
		// behind the cluster and every later change would be skipped as
		// stale. Stop accepting writes and say so in stats.
		f.n.mu.Lock()
		if f.n.failed == nil {
			f.n.failed = fmt.Errorf("could not apply entry %d: %v", l.Index, err)
		}
		f.n.mu.Unlock()
	}
	return err
}

// Snapshot runs between two Apply calls (raft does not apply while it
// runs), so the copy is the state after exactly the entries applied so far.
// Persist then streams the copy while raft goes on applying.
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	path := filepath.Join(f.n.cfg.Dir, fmt.Sprintf("fsm-%d.db.tmp", time.Now().UnixNano()))
	if _, err := f.n.db.WriteSnapshot(path); err != nil {
		os.Remove(path)
		return nil, err
	}
	return &fileSnapshot{path: path}, nil
}

// Restore replaces the database with a snapshot from the leader.
func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return f.n.db.Restore(rc)
}

type fileSnapshot struct{ path string }

func (s *fileSnapshot) Persist(sink raft.SnapshotSink) error {
	f, err := os.Open(s.path)
	if err == nil {
		_, err = io.Copy(sink, f)
		f.Close()
	}
	if err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fileSnapshot) Release() { os.Remove(s.path) }
