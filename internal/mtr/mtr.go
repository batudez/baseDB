// Package mtr implements mini-transactions: a group of page changes that is
// logged and becomes durable as one unit.
//
// A data structure (the B+ tree) fetches pages through an Mtr, changes them
// freely in the buffer pool, and calls Commit. Commit compares every changed
// page with its image from before the transaction, logs the differences as
// one WAL transaction (BEGIN, PAGE..., META, COMMIT) and makes it durable.
// The data structure itself contains no logging code.
//
// The Mtr also owns page allocation: Create takes a page from the free list
// (or grows the file), Free puts a page on the free list. Both are ordinary
// logged page and meta changes.
//
// See docs/ARCHITECTURE.md (weeks 3 and 5).
package mtr

import (
	"fmt"

	"baseDB/internal/buffer"
	"baseDB/internal/page"
	"baseDB/internal/wal"
)

// MetaStore holds the meta page fields (*pager.Pager).
type MetaStore interface {
	Meta() page.Meta
	UpdateMeta(fn func(m *page.Meta))
}

// Mtr is one mini-transaction. Every page it touches stays pinned and
// write-latched until Commit or Abort, so no other code can see or flush a
// half-done change. A page it changed stays latched until its log record is
// durable, so nothing sees a change that a crash could still undo, and no
// changed page can reach disk before its log record (the pages cannot be
// evicted while pinned).
//
// Commit is Prepare followed by Finish. Between the two the Mtr holds only
// the pages it changed, and the caller may let other work run: readers, and
// the next Mtr (which waits on any page it shares with this one).
//
// An Mtr is used by one goroutine and must end with exactly one Commit,
// Prepare+Finish, or Abort. Only one Mtr may be before its Prepare at a time
// (the caller serializes writers): it reads the meta, which a previous Mtr
// updates at its Prepare.
type Mtr struct {
	pool *buffer.Pool
	log  *wal.Log
	meta MetaStore

	pages []*entry // in order of first access
	index map[page.PageID]*entry

	// working is the meta as this Mtr sees it: allocations and frees change
	// FreeListHead here first, so a page freed earlier in the same Mtr can be
	// reused by a later Create. It reaches the MetaStore at Prepare.
	working     page.Meta
	metaChanged bool
	done        bool // Prepare (or Commit, Abort) was called

	// Between Prepare and Finish.
	pending   bool     // records appended, not yet flushed
	commitLSN page.LSN // LSN of the COMMIT record
	finished  bool
}

type entry struct {
	frame    *buffer.Frame
	before   page.Page // image at first access (all zeros for extended pages)
	extended bool      // allocated by growing the file; given back on Abort
	init     bool      // (re)formatted by this Mtr: logged as a full image
	dirty    bool
}

// Begin starts a mini-transaction.
func Begin(pool *buffer.Pool, log *wal.Log, meta MetaStore) *Mtr {
	return &Mtr{
		pool:    pool,
		log:     log,
		meta:    meta,
		index:   make(map[page.PageID]*entry),
		working: meta.Meta(),
	}
}

func (m *Mtr) track(f *buffer.Frame, extended bool) *entry {
	f.WLatch()
	e := &entry{frame: f, extended: extended}
	if !extended {
		e.before = *f.Page()
	}
	m.index[f.PageID()] = e
	m.pages = append(m.pages, e)
	return e
}

// Fetch returns page id, pinned and write-latched until the end of the Mtr.
func (m *Mtr) Fetch(id page.PageID) (*page.Page, error) {
	if e, ok := m.index[id]; ok {
		return e.frame.Page(), nil
	}
	f, err := m.pool.Fetch(id)
	if err != nil {
		return nil, err
	}
	return m.track(f, false).frame.Page(), nil
}

// Meta returns the meta fields as this Mtr sees them (including its own
// allocations, frees and UpdateMeta changes).
func (m *Mtr) Meta() page.Meta { return m.working }

// Create returns a new, empty page of type t. It reuses the first page of
// the free list if there is one, and grows the file otherwise. Either way the
// page is logged as a full image (an "init" record), since its previous
// contents are meaningless.
func (m *Mtr) Create(t page.Type) (*page.Page, error) {
	if head := m.working.FreeListHead; head != page.InvalidPageID {
		p, err := m.Fetch(head)
		if err != nil {
			return nil, err
		}
		if p.Type() != page.TypeFree {
			return nil, fmt.Errorf("mtr: free list head %d has type %d, not free", head, p.Type())
		}
		m.working.FreeListHead = p.NextFree()
		m.metaChanged = true
		p.Init(head, t)
		e := m.index[head]
		e.init, e.dirty = true, true
		return p, nil
	}

	f, err := m.pool.NewPage()
	if err != nil {
		return nil, err
	}
	e := m.track(f, true)
	e.init, e.dirty = true, true
	f.Page().SetType(t)
	return f.Page(), nil
}

// Free puts p, obtained from this Mtr, on the free list. The page must no
// longer be referenced by the data structure.
func (m *Mtr) Free(p *page.Page) {
	e := m.entryOf(p)
	p.InitFree(p.ID(), m.working.FreeListHead)
	m.working.FreeListHead = p.ID()
	m.metaChanged = true
	e.init, e.dirty = true, true
}

func (m *Mtr) entryOf(p *page.Page) *entry {
	e, ok := m.index[p.ID()]
	if !ok {
		panic(fmt.Sprintf("mtr: page %d was not obtained from this mini-transaction", p.ID()))
	}
	return e
}

// MarkDirty records that p, obtained from this Mtr, was changed.
func (m *Mtr) MarkDirty(p *page.Page) { m.entryOf(p).dirty = true }

// UpdateMeta changes the meta fields. The change is visible through Meta at
// once, logged with the transaction, and applied to the MetaStore at
// Prepare, so that the next mini-transaction allocates from the new free
// list even while this one is still waiting for its flush.
func (m *Mtr) UpdateMeta(fn func(meta *page.Meta)) {
	fn(&m.working)
	m.metaChanged = true
}

// DirtyPages lists the pages marked dirty, in order of first access.
func (m *Mtr) DirtyPages() []page.PageID {
	var ids []page.PageID
	for _, e := range m.pages {
		if e.dirty {
			ids = append(ids, e.frame.PageID())
		}
	}
	return ids
}

// Commit logs the changes and makes them durable: Prepare, then Finish.
// It returns the COMMIT record's LSN (0 if nothing changed). If it fails,
// see Prepare and Finish for what state is left.
func (m *Mtr) Commit() (page.LSN, error) {
	if err := m.Prepare(); err != nil {
		return 0, err
	}
	return m.Finish()
}

// Prepare does everything of a commit except waiting for the disk:
//
//  1. build the records: BEGIN, one PAGE record per changed page, META if the
//     meta fields or the page count changed, COMMIT.
//     A PAGE record is a full image ("init") if the page was created or freed
//     here, or if this is its first change since the last checkpoint
//     (pageLSN < log start); otherwise it is the byte diff against the
//     before-image. The full image on the first change after a checkpoint is
//     what lets recovery rebuild a torn page once the older log is gone.
//  2. append them to the log in one piece (they get consecutive LSNs)
//  3. stamp every changed page with the LSN of its PAGE record (pageLSN)
//  4. apply the meta change in memory, for the next mini-transaction
//  5. release the pages that were only read: nothing of them can be lost
//
// The changed pages stay pinned and write-latched until Finish. If the
// append fails, every change is undone (as by Abort) and the error returned;
// Finish must not be called then.
func (m *Mtr) Prepare() error {
	m.finishOnce()

	recs, stamps := m.buildRecords(m.log.StartLSN(), false)
	if len(recs) == 0 {
		return m.release(false) // nothing changed: Finish has nothing to wait for
	}

	txn := m.log.BeginTxn()
	commit := &wal.Record{Type: wal.TypeCommit}
	recs = append([]*wal.Record{{Type: wal.TypeBegin}}, recs...)
	recs = append(recs, commit)
	for _, r := range recs {
		r.TxnID = txn
	}
	if err := m.log.Append(recs...); err != nil {
		m.restore()
		m.release(true)
		return err
	}

	for _, s := range stamps {
		s.p.SetLSN(s.rec.LSN)
	}
	if m.metaChanged {
		working := m.working
		m.meta.UpdateMeta(func(meta *page.Meta) { *meta = working }) // keeps NextPageID
	}
	m.pending, m.commitLSN = true, commit.LSN
	return m.releaseClean()
}

// stamp ties a changed page to its PAGE record, whose LSN the page gets.
type stamp struct {
	p   *page.Page
	rec *wal.Record
}

// buildRecords is step 1 of Prepare: one PAGE record per changed page (a
// full image if the page is new or freed here, or if its pageLSN is below
// fullImageBelow, else a byte diff), then a META record if the meta fields
// or the page count changed, or always if alwaysMeta.
func (m *Mtr) buildRecords(fullImageBelow page.LSN, alwaysMeta bool) ([]*wal.Record, []stamp) {
	var stamps []stamp
	var recs []*wal.Record
	extended := false
	for _, e := range m.pages {
		if !e.dirty {
			continue
		}
		after := e.frame.Page()
		init := e.init
		var runs []wal.Run
		if !init {
			if runs = wal.Diff(&e.before, after); len(runs) == 0 {
				e.dirty = false // marked dirty, but nothing changed
				continue
			}
			init = e.before.LSN() < fullImageBelow // first change since the checkpoint
		}
		if init {
			runs = wal.Diff(&page.Page{}, after)
		}
		extended = extended || e.extended
		rec := &wal.Record{Type: wal.TypePage, PageID: after.ID(), Init: init, Runs: runs}
		recs = append(recs, rec)
		stamps = append(stamps, stamp{after, rec})
	}

	// Growing the file changed nextPageID in the pager, so it is logged too.
	if m.metaChanged || extended || alwaysMeta {
		snapshot := m.working
		snapshot.NextPageID = m.meta.Meta().NextPageID
		recs = append(recs, &wal.Record{Type: wal.TypeMeta, Meta: snapshot})
	}
	return recs, stamps
}

// Change ends the Mtr like Abort, but first returns its changes as a change
// (wal.EncodeChange) computed against replicated index base, for another
// node, or this one, to apply with Redo and SetMeta. Nothing is logged here
// and every page is restored: with replication, a node changes its pages
// only by applying a committed change (week 11).
//
// Diffs are kept as diffs (no full images): the full image after a
// checkpoint protects against torn pages in a node's own log, and each node
// decides that again when it logs the change it applies.
func (m *Mtr) Change(base uint64) ([]byte, error) {
	m.finishOnce()
	recs, _ := m.buildRecords(0, true)
	change, err := wal.EncodeChange(base, recs)
	m.restore()
	m.release(true)
	return change, err
}

// Redo applies one PAGE record of a change to the page it names, inside
// this Mtr: a new page (an ID the file does not have yet) is allocated, an
// init record starts from zeros, the runs are copied in, and the page is
// marked changed. The Mtr's Commit then logs it in this node's log.
//
// The change must have been computed against this node's current state
// (the caller checks its base): then new pages come in allocation order,
// and the next free ID is exactly the one the record names.
func (m *Mtr) Redo(r *wal.Record) error {
	if r.Type != wal.TypePage {
		return fmt.Errorf("mtr: Redo of a %v record", r.Type)
	}
	var p *page.Page
	if e, ok := m.index[r.PageID]; ok {
		p = e.frame.Page()
	} else if next := m.meta.Meta().NextPageID; r.PageID >= next {
		if r.PageID != next {
			return fmt.Errorf("mtr: change creates page %d, but the next new page here is %d", r.PageID, next)
		}
		f, err := m.pool.NewPage()
		if err != nil {
			return err
		}
		if f.PageID() != r.PageID {
			m.pool.DiscardNewPage(f.PageID())
			return fmt.Errorf("mtr: change creates page %d, the pool allocated %d", r.PageID, f.PageID())
		}
		e := m.track(f, true)
		e.init = true
		p = f.Page()
	} else {
		var err error
		if p, err = m.Fetch(r.PageID); err != nil {
			return err
		}
	}
	e := m.index[r.PageID]
	if r.Init {
		*p = page.Page{}
		e.init = true
	}
	for _, run := range r.Runs {
		copy(p.Data()[run.Off:], run.Data)
	}
	e.dirty = true
	return nil
}

// SetMeta replaces the meta fields as this Mtr sees them (logged and
// applied like UpdateMeta). NextPageID is not taken from m: the pager owns
// it, and Redo allocates new pages one by one.
func (m *Mtr) SetMeta(meta page.Meta) {
	m.working = meta
	m.metaChanged = true
}

// Finish completes a Prepare:
//
//  6. flush the log up to the COMMIT record (write + fsync): from here on
//     the transaction survives a crash
//  7. release latches and pins of the changed pages; they may now be read,
//     and written to the data file at any time (the buffer pool's WAL check
//     passes, their records are durable)
//
// It returns the COMMIT record's LSN (0 if nothing changed). If the flush
// fails, the changes are in memory but not durable; the caller must stop
// using the structure.
func (m *Mtr) Finish() (page.LSN, error) {
	if !m.done || m.finished {
		panic("mtr: Finish without Prepare, or called twice")
	}
	m.finished = true
	if !m.pending {
		return 0, nil
	}
	err := m.log.FlushUntil(m.commitLSN)
	if rerr := m.release(false); err == nil {
		err = rerr
	}
	return m.commitLSN, err
}

// Abort undoes everything the Mtr did: changed pages get their
// before-images back, pages allocated by growing the file are dropped and
// their IDs given back, and the meta changes are forgotten. Nothing is
// logged.
func (m *Mtr) Abort() {
	m.finishOnce()
	m.restore()
	m.release(true)
}

func (m *Mtr) finishOnce() {
	if m.done {
		panic("mtr: Commit or Abort called twice")
	}
	m.done = true
}

func (m *Mtr) restore() {
	for _, e := range m.pages {
		if !e.extended {
			*e.frame.Page() = e.before
			e.dirty = false
		}
	}
}

// release unlatches and unpins every page, newest first. On abort, pages
// that grew the file are discarded instead (newest first, as the pager can
// only give back its newest page ID).
func (m *Mtr) release(abort bool) error {
	var firstErr error
	for i := len(m.pages) - 1; i >= 0; i-- {
		e := m.pages[i]
		id := e.frame.PageID()
		e.frame.WUnlatch()
		var err error
		if abort && e.extended {
			err = m.pool.DiscardNewPage(id)
		} else {
			err = m.pool.Unpin(id, e.dirty)
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.pages, m.index = nil, nil
	return firstErr
}

// releaseClean unlatches and unpins the pages this Mtr only read, keeping
// the changed ones (in their order) for Finish.
func (m *Mtr) releaseClean() error {
	var firstErr error
	kept := m.pages[:0]
	for _, e := range m.pages {
		if e.dirty {
			kept = append(kept, e)
			continue
		}
		e.frame.WUnlatch()
		if err := m.pool.Unpin(e.frame.PageID(), false); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.pages, m.index = kept, nil
	return firstErr
}
