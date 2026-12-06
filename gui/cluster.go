package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"baseDB/internal/engine"
	"baseDB/internal/repl"
	"baseDB/internal/server"
)

// A demo cluster: real baseDB nodes (database, raft over TCP, server) run
// inside the app, in a temporary folder, so that a cluster can be shown and
// broken (stop the leader, watch a new one take over) without terminals.
type demoCluster struct {
	mu    sync.Mutex
	base  string
	peers map[string]string // id → raft address
	nodes []*demoNode
}

type demoNode struct {
	id, dir    string
	clientAddr string // where clients (and this app) connect
	raftAddr   string
	join       bool // added later: started empty, waits for addnode

	db   *engine.DB
	node *repl.Node
	srv  *server.Server
}

// freeAddr returns a free local TCP address (it stays the node's address
// across stops and starts).
func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

func newDemoCluster(n int) (*demoCluster, error) {
	base, err := os.MkdirTemp("", "basedb-demo-cluster-")
	if err != nil {
		return nil, err
	}
	c := &demoCluster{base: base, peers: map[string]string{}}
	for i := 1; i <= n; i++ {
		dn, err := c.newNode(fmt.Sprintf("n%d", i), false)
		if err != nil {
			c.destroy()
			return nil, err
		}
		c.peers[dn.id] = dn.raftAddr
	}
	for _, dn := range c.nodes {
		if err := c.start(dn); err != nil {
			c.destroy()
			return nil, err
		}
	}
	return c, nil
}

func (c *demoCluster) newNode(id string, join bool) (*demoNode, error) {
	ca, err := freeAddr()
	if err != nil {
		return nil, err
	}
	ra, err := freeAddr()
	if err != nil {
		return nil, err
	}
	dn := &demoNode{id: id, dir: filepath.Join(c.base, id), clientAddr: ca, raftAddr: ra, join: join}
	c.nodes = append(c.nodes, dn)
	return dn, nil
}

// start opens the node's database, joins raft and starts its server.
func (c *demoCluster) start(dn *demoNode) error {
	if dn.srv != nil {
		return nil
	}
	db, err := engine.Open(dn.dir, engine.Options{})
	if err != nil {
		return err
	}
	peers := c.peers
	if dn.join {
		peers = map[string]string{dn.id: dn.raftAddr}
	}
	node, err := repl.Start(db, repl.Config{
		ID: dn.id, Addr: dn.raftAddr, Peers: peers, Dir: filepath.Join(dn.dir, "raft"), Join: dn.join,
		Fast: true, LogOutput: io.Discard,
		// Small numbers, so snapshots and log truncation show up in a demo.
		SnapshotThreshold: 500, TrailingLogs: 200, SnapshotInterval: 2 * time.Second,
	})
	if err != nil {
		db.Close()
		return err
	}
	srv := server.New(db, server.Options{Dir: dn.dir})
	if err := srv.Listen(dn.clientAddr); err != nil {
		node.Shutdown()
		db.Close()
		return err
	}
	dn.db, dn.node, dn.srv = db, node, srv
	return nil
}

// stop shuts the node down as a clean stop would: clients are
// disconnected, raft leaves, the database is closed.
func (c *demoCluster) stop(dn *demoNode) {
	if dn.srv == nil {
		return
	}
	dn.srv.Close()
	dn.node.Shutdown()
	dn.db.Close()
	dn.db, dn.node, dn.srv = nil, nil, nil
}

func (c *demoCluster) find(id string) *demoNode {
	for _, dn := range c.nodes {
		if dn.id == id {
			return dn
		}
	}
	return nil
}

func (c *demoCluster) addrs() []string {
	var out []string
	for _, dn := range c.nodes {
		out = append(out, dn.clientAddr)
	}
	return out
}

// idOf returns the node ID of a client address ("" if unknown).
func (c *demoCluster) idOf(addr string) string {
	for _, dn := range c.nodes {
		if dn.clientAddr == addr {
			return dn.id
		}
	}
	return ""
}

func (c *demoCluster) destroy() {
	for _, dn := range c.nodes {
		c.stop(dn)
	}
	os.RemoveAll(c.base)
}
