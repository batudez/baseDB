package engine

import (
	"errors"
	"fmt"

	"baseDB/internal/btree"
	"baseDB/internal/wal"
)

// Replication (week 11, docs/ARCHITECTURE.md §11).
//
// With a Replicator, the database is one node of a cluster that agrees on a
// replicated log (Raft, internal/repl). A node changes its pages only by
// applying committed entries of that log, the leader included:
//
//	leader:  commit → BuildChange (records computed, pages restored)
//	         → Propose(change): replicated, committed by a majority
//	every node, in log order: ApplyReplicated(index, change)
//	         → the records applied as a local mini-transaction, logged in the
//	           node's own WAL with LastAppliedIndex = index in its META record
//	leader:  Propose returns, the transaction's commit returns
//
// Each node keeps its own WAL, checkpoints and crash recovery; the
// replicated log only decides what is committed and in which order.
// Followers serve reads (read committed) and refuse writes.

var (
	// ErrReadOnly: this node is a follower; writes go to the leader.
	ErrReadOnly = errors.New("engine: read-only replica")

	// ErrStaleChange: a replicated change was computed against another
	// state than this node's (a leader that lost its leadership while it
	// built it). Every node skips it alike.
	ErrStaleChange = errors.New("engine: stale replicated change")

	// ErrNotReplicated: the change could not be committed in the cluster
	// (no majority, the leader changed, timeout). It may or may not be
	// applied later, by the new leader's log.
	ErrNotReplicated = errors.New("engine: change not replicated")
)

// Replicator is the replicated log a DB writes through.
type Replicator interface {
	// Writable returns nil if this node is the leader, otherwise an error
	// wrapping ErrReadOnly (naming the leader if known). Cheap.
	Writable() error
	// BeginWrite is Writable, plus: it waits until every entry already in
	// the log is applied here, so that a change built now is built on the
	// latest state (a new leader may still have entries to apply).
	BeginWrite() error
	// Propose replicates change and returns once it is committed and
	// applied on this node; then the error is ApplyReplicated's. Errors of
	// the log itself wrap ErrNotReplicated or ErrReadOnly.
	Propose(change []byte) error
	// Stats returns name/value rows for the stats command.
	Stats() [][2]string
	// AddNode adds a node to the cluster, RemoveNode removes one (leader
	// only); TakeSnapshot snapshots this node now (week 12).
	AddNode(id, addr string) error
	RemoveNode(id string) error
	TakeSnapshot() error
}

// ErrNotClustered: a cluster command on a database without replication.
var ErrNotClustered = errors.New("engine: not a cluster node (start the server with -raft-id)")

// AddNode, RemoveNode and TakeSnapshot pass the admin commands of the same
// names to the replicated log.
func (db *DB) AddNode(id, addr string) error {
	if db.repl == nil {
		return ErrNotClustered
	}
	return db.repl.AddNode(id, addr)
}

func (db *DB) RemoveNode(id string) error {
	if db.repl == nil {
		return ErrNotClustered
	}
	return db.repl.RemoveNode(id)
}

func (db *DB) TakeSnapshot() error {
	if db.repl == nil {
		return ErrNotClustered
	}
	return db.repl.TakeSnapshot()
}

// SetReplicator makes db a node of a replicated cluster. Call it once,
// right after Open, before any write.
func (db *DB) SetReplicator(r Replicator) { db.repl = r }

func (db *DB) replicationStats() [][2]string {
	if db.repl == nil {
		return nil
	}
	return db.repl.Stats()
}

// LastAppliedIndex returns the last replicated log entry applied to db
// (0 without replication).
func (db *DB) LastAppliedIndex() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.lastApplied()
}

// lastApplied is LastAppliedIndex for callers that hold the DB lock (a
// second RLock could wait behind a waiting writer and deadlock).
func (db *DB) lastApplied() uint64 { return db.pg.Meta().LastAppliedIndex }

// writable is the check of every write: on a follower it fails at once,
// before the transaction locks or defers anything.
func (db *DB) writable() error {
	if db.repl == nil {
		return nil
	}
	return db.repl.Writable()
}

// replicate is applyOps with a Replicator: build the change on the latest
// state, propose it, and return once it is applied here. replMu keeps the
// next change from being built before this one is applied (its records
// would be computed against pages about to change).
func (db *DB) replicate(ops []btree.Op) error {
	db.replMu.Lock()
	defer db.replMu.Unlock()
	if err := db.repl.BeginWrite(); err != nil {
		return err
	}
	if err := db.begin(); err != nil {
		return err
	}
	change, err := db.tree.BuildChange(ops, db.lastApplied())
	db.end() // not held while waiting: applying the change needs it
	if err != nil {
		return err
	}
	return db.repl.Propose(change)
}

// ApplyReplicated applies the committed entry index of the replicated log.
// The replicated log calls it on every node, in log order.
//
//   - index ≤ LastAppliedIndex: already applied (the log replays its
//     entries after a restart); nothing to do
//   - the change's base ≠ LastAppliedIndex: computed against another state;
//     skipped (ErrStaleChange), on every node alike
//   - otherwise: applied and logged, with LastAppliedIndex = index in the
//     same atomic WAL transaction
func (db *DB) ApplyReplicated(index uint64, change []byte) error {
	if err := db.begin(); err != nil {
		return err
	}
	err := db.applyReplicatedLocked(index, change)
	db.end()
	if err != nil {
		return err
	}
	return db.maybeCheckpoint()
}

func (db *DB) applyReplicatedLocked(index uint64, change []byte) error {
	base, recs, err := wal.DecodeChange(change)
	if err != nil {
		return err
	}
	last := db.lastApplied()
	if index <= last {
		return nil
	}
	if base != last {
		return fmt.Errorf("%w: entry %d was built on entry %d, this node is at %d", ErrStaleChange, index, base, last)
	}
	return db.tree.ApplyRecords(recs, index)
}
