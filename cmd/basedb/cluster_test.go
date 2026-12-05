package main

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"baseDB/client"
	"baseDB/internal/engine"
	"baseDB/internal/page"
	cluster "baseDB/internal/repl"
	"baseDB/internal/server"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// syncBuf is a bytes.Buffer safe for the server goroutine to write while
// the test reads it.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type clusterNode struct {
	id, dir, addr string
	stop          chan os.Signal
	done          chan int
	out, errOut   syncBuf
}

// TestClusterOverTCP runs three cluster nodes as servers, with raft over
// real TCP, and uses them through the client library: writes go to the
// leader, followers answer reads and refuse writes with ERR READONLY,
// stats shows the replication rows, and at the end every node's data file
// is the same, page for page.
func TestClusterOverTCP(t *testing.T) {
	peers := map[string]string{}
	var nodes []*clusterNode
	for i := 1; i <= 3; i++ {
		n := &clusterNode{id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addr: freeAddr(t), stop: make(chan os.Signal, 1), done: make(chan int, 1)}
		peers[n.id] = freeAddr(t)
		nodes = append(nodes, n)
	}
	for _, n := range nodes {
		rc := &cluster.Config{ID: n.id, Addr: peers[n.id], Peers: peers}
		go func(n *clusterNode) {
			n.done <- serveMode(n.dir, n.addr, engine.Options{NoSync: true}, server.Options{Dir: n.dir}, rc, &n.out, &n.errOut, n.stop)
		}(n)
	}
	defer func() {
		for _, n := range nodes {
			if n.stop != nil {
				n.stop <- syscall.SIGTERM
				<-n.done
			}
		}
	}()

	// Find the leader through stats.
	var leader *clusterNode
	conns := map[string]*client.Client{}
	deadline := time.Now().Add(15 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for _, n := range nodes {
			c := conns[n.id]
			if c == nil {
				var err error
				if c, err = client.Dial(n.addr); err != nil {
					continue
				}
				conns[n.id] = c
			}
			r, err := c.Do("stats")
			if err != nil {
				continue
			}
			for _, row := range r.Rows {
				if string(row.Key) == "replication" && strings.Contains(string(row.Value), ", leader, ") {
					leader = n
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader == nil {
		for _, n := range nodes {
			t.Logf("%s: %s %s", n.id, n.out.String(), n.errOut.String())
		}
		t.Fatal("no leader found through stats")
	}

	lc := conns[leader.id]
	for i := 0; i < 300; i++ {
		if err := lc.Put([]byte(fmt.Sprintf("key%04d", i)), bytes.Repeat([]byte{'v'}, 50+i%700)); err != nil {
			t.Fatalf("put through the leader: %v", err)
		}
	}
	if _, err := lc.Delete([]byte("key0007")); err != nil {
		t.Fatal(err)
	}

	for _, n := range nodes {
		if n == leader {
			continue
		}
		c := conns[n.id]
		// Wait until the follower has applied the last write.
		var ok bool
		for i := 0; i < 300 && !ok; i++ {
			_, ok, _ = c.Get([]byte("key0299"))
			if !ok {
				time.Sleep(10 * time.Millisecond)
			}
		}
		if !ok {
			t.Fatalf("%s never received key0299", n.id)
		}
		// The delete came after key0299: a follower applies each entry a
		// little after the leader commits it, so wait for it as well.
		found := true
		for i := 0; i < 300 && found; i++ {
			if _, found, _ = c.Get([]byte("key0007")); found {
				time.Sleep(10 * time.Millisecond)
			}
		}
		if found {
			t.Fatalf("%s still has the deleted key0007", n.id)
		}
		err := c.Put([]byte("x"), []byte("y"))
		if !errors.Is(err, client.ErrReadOnly) || !strings.Contains(err.Error(), leader.id) {
			t.Fatalf("%s: put on a follower = %v, want ERR READONLY naming %s", n.id, err, leader.id)
		}
		r, err := c.Do("stats")
		if err != nil {
			t.Fatal(err)
		}
		rows := map[string]string{}
		for _, row := range r.Rows {
			rows[string(row.Key)] = string(row.Value)
		}
		for _, name := range []string{"replication", "cluster", "raft log", "applied here", "leader contact"} {
			if rows[name] == "" {
				t.Errorf("%s: stats has no %q row: %v", n.id, name, rows)
			}
		}
	}

	// A fourth node joins (-raft-join): empty, it waits until the leader
	// adds it with the addnode command, then receives the data.
	n4 := &clusterNode{id: "n4", dir: t.TempDir(), addr: freeAddr(t), stop: make(chan os.Signal, 1), done: make(chan int, 1)}
	n4raft := freeAddr(t)
	nodes = append(nodes, n4)
	rc4 := &cluster.Config{ID: "n4", Addr: n4raft, Peers: map[string]string{"n4": n4raft}, Join: true}
	go func() {
		n4.done <- serveMode(n4.dir, n4.addr, engine.Options{NoSync: true}, server.Options{Dir: n4.dir}, rc4, &n4.out, &n4.errOut, n4.stop)
	}()
	if _, err := lc.Do("snapshot"); err != nil {
		t.Fatalf("snapshot on the leader: %v", err)
	}
	if r, err := lc.Do("addnode", "n4", n4raft); err != nil {
		t.Fatalf("addnode: %v", err)
	} else if !strings.Contains(r.Message, "added n4") {
		t.Fatalf("addnode answered %q", r.Message)
	}
	var c4 *client.Client
	for i := 0; i < 500; i++ {
		if c4 == nil {
			c4, _ = client.Dial(n4.addr)
		}
		if c4 != nil {
			if _, ok, _ := c4.Get([]byte("key0299")); ok {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c4 == nil {
		t.Fatal("n4 does not answer")
	}
	conns["n4"] = c4
	if _, ok, _ := c4.Get([]byte("key0299")); !ok {
		t.Fatalf("n4 never received the data: %s", n4.errOut.String())
	}
	// All four must have applied the same last entry before the comparison.
	r, _ := lc.Do("stats")
	var leaderApplied string
	for _, row := range r.Rows {
		if string(row.Key) == "applied here" {
			leaderApplied = strings.Fields(string(row.Value))[1]
		}
	}
	for _, n := range nodes {
		for i := 0; i < 300; i++ {
			r, _ := conns[n.id].Do("stats")
			done := false
			for _, row := range r.Rows {
				if string(row.Key) == "applied here" && strings.Fields(string(row.Value))[1] == leaderApplied {
					done = true
				}
			}
			if done {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Checkpoint everywhere (allowed on followers: local), stop, compare.
	for _, n := range nodes {
		if _, err := conns[n.id].Do("checkpoint"); err != nil {
			t.Fatalf("%s checkpoint: %v", n.id, err)
		}
		conns[n.id].Close()
	}
	for _, n := range nodes {
		n.stop <- syscall.SIGTERM
		if code := <-n.done; code != 0 {
			t.Fatalf("%s exited %d: %s", n.id, code, n.errOut.String())
		}
		n.stop = nil
	}
	var ref []byte
	for _, n := range nodes {
		b, err := os.ReadFile(filepath.Join(n.dir, engine.DataFileName))
		if err != nil {
			t.Fatal(err)
		}
		for off := 0; off+page.PageSize <= len(b); off += page.PageSize {
			clear(b[off+8 : off+16])  // LSN: each node numbers its own log
			clear(b[off+24 : off+28]) // CRC32C, which covers the LSN
		}
		if ref == nil {
			ref = b
		} else if !bytes.Equal(b, ref) {
			t.Fatalf("%s's data file differs from n1's", n.id)
		}
	}
}

// TestClusterFlags: the three raft flags go together, and only with -serve.
func TestClusterFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-raft-id", "n1", "get", "k"},
		{"-serve", "127.0.0.1:0", "-raft-id", "n1"},
		{"-serve", "127.0.0.1:0", "-raft-id", "n1", "-raft-addr", "127.0.0.1:1", "-raft-peers", "n1"},
	} {
		var out, errOut bytes.Buffer
		if code := run(append([]string{"-dir", t.TempDir()}, args...), strings.NewReader(""), &out, &errOut, false); code != 2 {
			t.Errorf("%v: exit %d, want 2 (%s)", args, code, errOut.String())
		}
	}
}
