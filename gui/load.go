package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// loadGen writes continuously from several clients, so the dashboard and
// the cluster view have something to show (and a failover can be watched
// while writes go on).
type loadGen struct {
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	ops     atomic.Int64
	errs    atomic.Int64
	lastErr atomic.Value // string
	clients int
}

// LoadInfo is the load generator's state.
type LoadInfo struct {
	Running bool   `json:"running"`
	Clients int    `json:"clients"`
	Ops     int64  `json:"ops"`
	Errors  int64  `json:"errors"`
	LastErr string `json:"lastError"`
}

// startLoad runs clients writers; each gets its own backend from open
// (re-opened after an error, e.g. a leader change) and writes keys
// load:<writer>:<n> with 100-byte values.
func startLoad(clients int, open func() (backend, error)) *loadGen {
	ctx, cancel := context.WithCancel(context.Background())
	g := &loadGen{cancel: cancel, clients: clients}
	g.lastErr.Store("")
	value := strings.Repeat("v", 100)
	for w := 0; w < clients; w++ {
		g.wg.Add(1)
		go func(w int) {
			defer g.wg.Done()
			var b backend
			defer func() {
				if b != nil {
					b.Close()
				}
			}()
			for n := 0; ctx.Err() == nil; n++ {
				if b == nil {
					var err error
					if b, err = open(); err != nil {
						g.fail(err.Error())
						sleep(ctx, 300*time.Millisecond)
						continue
					}
				}
				resp, err := b.Exec("put", fmt.Sprintf("load:%02d:%08d", w, n), value)
				switch {
				case err != nil:
					g.fail(err.Error())
					b.Close()
					b = nil
				case resp.Err() != nil:
					g.fail(resp.Err().Error())
					b.Close() // maybe not the leader any more: find it again
					b = nil
					sleep(ctx, 200*time.Millisecond)
				default:
					g.ops.Add(1)
				}
			}
		}(w)
	}
	return g
}

func (g *loadGen) fail(msg string) {
	g.errs.Add(1)
	g.lastErr.Store(msg)
}

func (g *loadGen) stop() {
	g.cancel()
	g.wg.Wait()
}

func (g *loadGen) info() LoadInfo {
	if g == nil {
		return LoadInfo{}
	}
	return LoadInfo{Running: true, Clients: g.clients, Ops: g.ops.Load(), Errors: g.errs.Load(), LastErr: g.lastErr.Load().(string)}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
