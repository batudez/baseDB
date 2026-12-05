package engine

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The tree latch covers a writer's page changes, not its fsync (btree
// mutate, docs/ARCHITECTURE.md §10). These tests check the two sides:
// readers keep running during commits, and still only ever see committed,
// whole states while the tree splits and frees pages under them.

// TestReadersDuringStructureChanges: readers check, while writers update
// counters and churn other keys (splits, emptied leaves freed, the tree
// growing and shrinking), that every counter key always exists and that no
// counter ever goes backwards. A reader that saw a half-done change, a
// stale root or a freed page would find a key missing, read garbage, or see
// an old value after a newer one.
//
// With group commit off, writers also overlap each other: one changes pages
// while another waits for its fsync. That needs the meta (free list) to be
// applied at Prepare, or the second writer would allocate a page the first
// one already took.
func TestReadersDuringStructureChanges(t *testing.T) {
	for _, gc := range []bool{true, false} {
		t.Run(fmt.Sprintf("groupCommit=%v", gc), func(t *testing.T) {
			readersDuringStructureChanges(t, !gc)
		})
	}
}

func readersDuringStructureChanges(t *testing.T, noGroupCommit bool) {
	opts := fast
	opts.PoolFrames = 64 // small: pages are evicted and read back during the test
	opts.NoGroupCommit = noGroupCommit
	db := mustOpen(t, t.TempDir(), opts)
	defer db.Close()

	const counters = 40
	ckey := func(i int) []byte { return []byte(fmt.Sprintf("c%03d", i)) }
	for i := 0; i < counters; i++ {
		must(t, db.Put(ckey(i), []byte("0")))
	}

	stop := make(chan struct{})
	var failed atomic.Value
	fail := func(format string, args ...any) {
		failed.CompareAndSwap(nil, fmt.Sprintf(format, args...))
	}
	var wg sync.WaitGroup

	// Writers: each owns some counters and bumps them, one key per commit.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for n := 1; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				for i := w; i < counters; i += 4 {
					if err := db.Put(ckey(i), []byte(strconv.Itoa(n))); err != nil {
						fail("put counter: %v", err)
						return
					}
				}
			}
		}(w)
	}
	// Churn: batches of 200 big values inserted, then deleted, so leaves
	// split, empty out and are freed, and the root changes. Two churners on
	// separate key ranges, so that two writers allocate and free pages at
	// the same time (with group commit off, one while the other syncs).
	for c := 0; c < 2; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			big := make([]byte, 400)
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, del := range []bool{false, true} {
					tx, err := db.Begin()
					if err != nil {
						fail("begin: %v", err)
						return
					}
					for i := 0; i < 200; i++ {
						k := []byte(fmt.Sprintf("m%d-%05d", c, i))
						if del {
							_, err = tx.Delete(k)
						} else {
							err = tx.Put(k, big)
						}
						if err != nil {
							fail("churn: %v", err)
							tx.Rollback()
							return
						}
					}
					if err := tx.Commit(); err != nil {
						fail("churn commit: %v", err)
						return
					}
				}
			}
		}(c)
	}
	// Readers: counters must exist and never go backwards; scans must stay sorted.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := make([]int, counters)
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := 0; i < counters; i++ {
					v, ok, err := db.Get(ckey(i))
					if err != nil || !ok {
						fail("get %s: found=%v err=%v", ckey(i), ok, err)
						return
					}
					n, err := strconv.Atoi(string(v))
					if err != nil {
						fail("get %s: value %q is not a counter", ckey(i), v)
						return
					}
					if n < last[i] {
						fail("counter %s went back from %d to %d", ckey(i), last[i], n)
						return
					}
					last[i] = n
				}
				var prev []byte
				it := db.Scan(nil, nil)
				for it.Next() {
					if prev != nil && string(it.Key()) <= string(prev) {
						fail("scan out of order: %q after %q", it.Key(), prev)
						return
					}
					prev = append(prev[:0], it.Key()...)
				}
				if err := it.Err(); err != nil {
					fail("scan: %v", err)
					return
				}
			}
		}()
	}

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	if msg := failed.Load(); msg != nil {
		t.Fatal(msg)
	}
	must(t, db.Verify())
}

// TestReadsDuringCommits measures what the change is for: random point
// reads while a writer commits random keys with a real fsync. With the tree
// latch held through the fsync, every reader waited for every fsync. Now a
// reader waits only if it needs the page a commit changed. Keys are random
// on both sides: readers and a writer that both move forward through the
// keys form a convoy (the reader keeps catching up with the writer's next
// latched leaf), which no real workload does. The bound is loose (25%)
// because timings vary.
func TestReadsDuringCommits(t *testing.T) {
	if testing.Short() {
		t.Skip("measures throughput for several seconds")
	}
	db := mustOpen(t, t.TempDir(), Options{PoolFrames: 4096}) // real fsync
	defer db.Close()
	const n = 10_000
	for start := 0; start < n; start += 1000 {
		tx, err := db.Begin()
		must(t, err)
		for i := start; i < start+1000; i++ {
			must(t, tx.Put([]byte(fmt.Sprintf("k%06d", i)), make([]byte, 100)))
		}
		must(t, tx.Commit())
	}

	run := func(writers int) (reads, writes float64) {
		var stop atomic.Bool
		var r, w atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(g)))
				for !stop.Load() {
					if _, _, err := db.Get([]byte(fmt.Sprintf("k%06d", rng.Intn(n)))); err != nil {
						t.Error(err)
						return
					}
					r.Add(1)
				}
			}(g)
		}
		for g := 0; g < writers; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(100 + g)))
				for i := 0; !stop.Load(); i++ {
					v := make([]byte, 100)
					v[0], v[1] = byte(i), byte(i>>8) // a real change: an unchanged value logs nothing
					if err := db.Put([]byte(fmt.Sprintf("k%06d", rng.Intn(n))), v); err != nil {
						t.Error(err)
						return
					}
					w.Add(1)
				}
			}(g)
		}
		const d = 2 * time.Second
		time.Sleep(d)
		stop.Store(true)
		wg.Wait()
		return float64(r.Load()) / d.Seconds(), float64(w.Load()) / d.Seconds()
	}

	alone, _ := run(0)
	with, writes := run(1)
	t.Logf("4 readers alone: %.0f reads/s; with 1 writer: %.0f reads/s (%.0f%%), %.0f writes/s",
		alone, with, 100*with/alone, writes)
	if with < alone/4 {
		t.Fatalf("one writer cut reads to %.1f%% (%.0f of %.0f/s): readers are waiting for the writer's fsync",
			100*with/alone, with, alone)
	}
}
