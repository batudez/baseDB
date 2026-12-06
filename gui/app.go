package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/wailsapp/wails/v2/pkg/runtime"

	"baseDB/internal/engine"
	"baseDB/internal/protocol"
	"baseDB/internal/server"
)

// App is what the window calls (every exported method is bound to the
// frontend by Wails). It holds one connection at a time: a local database
// folder, a server, or a cluster (several servers, or the demo cluster).
type App struct {
	ctx context.Context

	mu    sync.Mutex
	mode  string   // "", "local", "remote"
	where string   // the folder, or the addresses
	loc   *local   // mode local
	dir   string   // mode local
	addrs []string // mode remote: every node's client address
	conns map[string]*remote
	pin   string // remote: the node the panels use; "" = the leader

	// The console has its own lock: a command may wait (for a transaction
	// lock, say), and the other panels must not wait with it.
	cmu         sync.Mutex
	console     backend
	consoleTx   bool
	consoleAddr string

	demo *demoCluster
	load *loadGen
}

func NewApp() *App { return &App{} }

func (a *App) startup(ctx context.Context) { a.ctx = ctx }

// shutdown runs when the window closes: everything is closed cleanly.
func (a *App) shutdown(ctx context.Context) { a.Disconnect() }

// ---- connecting -----------------------------------------------------------

// Info describes the current connection.
type Info struct {
	Mode    string   `json:"mode"` // "", "local", "remote"
	Where   string   `json:"where"`
	Nodes   []string `json:"nodes"`
	Pin     string   `json:"pin"`
	Demo    bool     `json:"demo"`
	Cluster bool     `json:"cluster"`
}

func (a *App) Info() Info {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.infoLocked()
}

func (a *App) infoLocked() Info {
	return Info{Mode: a.mode, Where: a.where, Nodes: append([]string(nil), a.addrs...), Pin: a.pin,
		Demo: a.demo != nil, Cluster: a.mode == "remote" && len(a.addrs) > 1}
}

// ChooseFolder opens the system's folder picker ("" if cancelled).
func (a *App) ChooseFolder(title string) (string, error) {
	return runtime.OpenDirectoryDialog(a.ctx, runtime.OpenDialogOptions{Title: title, CanCreateDirectories: true})
}

// CreateDatabase creates a new database in dir, which must be empty or not
// exist yet, and opens it.
func (a *App) CreateDatabase(dir string) (Info, error) {
	if dir == "" {
		return Info{}, errors.New("choose a folder")
	}
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		if _, err := os.Stat(filepath.Join(dir, engine.DataFileName)); err == nil {
			return Info{}, errors.New("this folder already holds a database: use Open")
		}
		return Info{}, errors.New("choose an empty folder for a new database")
	}
	return a.openLocal(dir)
}

// OpenDatabase opens the existing database in dir.
func (a *App) OpenDatabase(dir string) (Info, error) {
	if _, err := os.Stat(filepath.Join(dir, engine.DataFileName)); err != nil {
		return Info{}, errors.New("no database in this folder (data.db is missing): use Create")
	}
	return a.openLocal(dir)
}

func (a *App) openLocal(dir string) (Info, error) {
	a.Disconnect()
	l, err := openLocal(dir)
	if err != nil {
		if errors.Is(err, engine.ErrLocked) {
			return Info{}, errors.New("this database is open in another basedb process")
		}
		return Info{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mode, a.where, a.loc, a.dir = "local", dir, l, dir
	a.cmu.Lock()
	a.console, a.consoleTx = &sessionBackend{sess: l.session(dir)}, false
	a.cmu.Unlock()
	return a.infoLocked(), nil
}

// Connect connects to a server, or to a cluster: several addresses
// separated by commas, one per node.
func (a *App) Connect(addrs string) (Info, error) {
	var list []string
	for _, s := range strings.Split(addrs, ",") {
		if s = strings.TrimSpace(s); s != "" {
			list = append(list, s)
		}
	}
	if len(list) == 0 {
		return Info{}, errors.New("enter a server address, e.g. 127.0.0.1:7070")
	}
	a.Disconnect()
	return a.connectRemote(list, nil)
}

func (a *App) connectRemote(list []string, demo *demoCluster) (Info, error) {
	conns := map[string]*remote{}
	var lastErr error
	for _, addr := range list {
		r, err := dialRemote(addr)
		if err != nil {
			lastErr = err
			continue
		}
		conns[addr] = r
	}
	if len(conns) == 0 {
		return Info{}, fmt.Errorf("cannot connect: %v", lastErr)
	}
	a.mu.Lock()
	a.mode, a.where, a.addrs, a.conns, a.pin, a.demo = "remote", strings.Join(list, ", "), list, conns, "", demo
	a.mu.Unlock()
	a.reopenConsole()
	return a.Info(), nil
}

// StartDemoCluster starts a 3-node cluster inside the app and connects to it.
func (a *App) StartDemoCluster() (Info, error) {
	a.Disconnect()
	c, err := newDemoCluster(3)
	if err != nil {
		return Info{}, err
	}
	return a.connectRemote(c.addrs(), c)
}

// Disconnect closes the connection (and stops a demo cluster and the load).
func (a *App) Disconnect() {
	a.StopLoad()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cmu.Lock()
	if a.console != nil {
		a.console.Close()
	}
	a.cmu.Unlock()
	if a.loc != nil {
		a.loc.Close()
	}
	for _, r := range a.conns {
		r.Close()
	}
	if a.demo != nil {
		a.demo.destroy()
	}
	a.mode, a.where, a.loc, a.dir = "", "", nil, ""
	a.addrs, a.conns, a.pin, a.demo = nil, nil, "", nil
	a.cmu.Lock()
	a.console, a.consoleTx, a.consoleAddr = nil, false, ""
	a.cmu.Unlock()
}

// Pin makes the panels use one node ("" = always the leader).
func (a *App) Pin(addr string) {
	a.mu.Lock()
	a.pin = addr
	a.mu.Unlock()
	a.reopenConsole()
}

// ---- choosing the node --------------------------------------------------

// conn returns the backend the panels use: the local database, the pinned
// node, or the leader (any reachable node if there is none).
func (a *App) conn() (backend, error) {
	a.mu.Lock()
	mode, loc, pin, addrs := a.mode, a.loc, a.pin, a.addrs
	a.mu.Unlock()
	switch mode {
	case "local":
		return loc, nil
	case "":
		return nil, errors.New("not connected: create or open a database, or connect to a server")
	}
	if pin != "" {
		return a.remoteAt(pin)
	}
	if len(addrs) == 1 {
		return a.remoteAt(addrs[0])
	}
	if addr := a.leaderAddr(); addr != "" {
		return a.remoteAt(addr)
	}
	for _, addr := range addrs {
		if r, err := a.remoteAt(addr); err == nil {
			return r, nil
		}
	}
	return nil, errors.New("no node answers")
}

// remoteAt returns the connection to addr, dialing again if it broke.
func (a *App) remoteAt(addr string) (*remote, error) {
	a.mu.Lock()
	r := a.conns[addr]
	a.mu.Unlock()
	if r != nil {
		if _, err := r.Exec("ping"); err == nil {
			return r, nil
		}
		r.Close()
	}
	r, err := dialRemote(addr)
	if err != nil {
		return nil, fmt.Errorf("%s does not answer", addr)
	}
	a.mu.Lock()
	if a.conns != nil {
		a.conns[addr] = r
	}
	a.mu.Unlock()
	return r, nil
}

// leaderAddr asks the nodes which one is the leader ("" if none knows).
func (a *App) leaderAddr() string {
	for _, n := range a.Nodes() {
		if n.Up && n.Role == "leader" {
			return n.Addr
		}
	}
	return ""
}

// exec runs a command on the panels' node. A write sent to a follower
// (the leader just changed) is sent again to the new leader once.
func (a *App) exec(args ...string) (protocol.Response, error) {
	b, err := a.conn()
	if err != nil {
		return protocol.Response{}, err
	}
	resp, err := b.Exec(args...)
	a.mu.Lock()
	pinned := a.pin != ""
	a.mu.Unlock()
	if !pinned && (err != nil || resp.Code == protocol.CodeReadOnly) {
		if b2, err2 := a.conn(); err2 == nil && b2 != b {
			return b2.Exec(args...)
		}
	}
	return resp, err
}

// ---- data browser -----------------------------------------------------------

// Entry is one key and its value, as text the window can show and edit.
type Entry struct {
	Key         string `json:"key"`    // shown: as is if plain text, else quoted with escapes
	KeyB64      string `json:"keyB64"` // the exact bytes, to refer to the key
	Value       string `json:"value"`
	Size        int    `json:"size"`
	KeyBinary   bool   `json:"keyBinary"`
	ValueBinary bool   `json:"valueBinary"`
}

// Page is one page of the data browser.
type Page struct {
	Entries []Entry `json:"entries"`
	Total   int     `json:"total"` // keys in the range
	More    bool    `json:"more"`
	Next    string  `json:"next"` // keyB64 to continue after
}

func entry(k, v []byte) Entry {
	return Entry{Key: show(k), KeyB64: base64.StdEncoding.EncodeToString(k), Value: show(v), Size: len(v),
		KeyBinary: !plain(k), ValueBinary: !plain(v)}
}

// plain: printable UTF-8 text that does not start with a quote, shown and
// edited as it is; anything else is shown quoted, with the terminal's
// escapes (\n, \t, \xHH, ...).
func plain(b []byte) bool {
	if len(b) == 0 || !utf8.Valid(b) || b[0] == '"' {
		return false
	}
	for _, r := range string(b) {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

func show(b []byte) string {
	if plain(b) {
		return string(b)
	}
	return protocol.Quote(b)
}

// parseArg reads a key or value typed in the window: text starting with a
// double quote uses the terminal's quoting and escapes; anything else is
// taken as it is.
func parseArg(s string) ([]byte, error) {
	if !strings.HasPrefix(s, `"`) {
		return []byte(s), nil
	}
	args, err := protocol.Tokenize(s)
	if err != nil {
		return nil, err
	}
	if len(args) != 1 {
		return nil, errors.New(`write one quoted string, e.g. "a\tb", or plain text without a leading quote`)
	}
	return []byte(args[0]), nil
}

// Browse returns up to limit keys starting with prefix, after the key
// after (a keyB64 from the previous page, "" to start).
func (a *App) Browse(prefix, after string, limit int) (Page, error) {
	p, err := parseArg(prefix)
	if err != nil {
		return Page{}, err
	}
	args := []string{"scan"}
	if len(p) > 0 {
		args = []string{"prefix", string(p)}
	}
	resp, err := a.exec(args...)
	if err != nil {
		return Page{}, err
	}
	if e := resp.Err(); e != nil {
		return Page{}, e
	}
	start := 0
	if after != "" {
		ak, _ := base64.StdEncoding.DecodeString(after)
		start = sort.Search(len(resp.Rows), func(i int) bool { return string(resp.Rows[i].Key) > string(ak) })
	}
	if limit <= 0 {
		limit = 100
	}
	page := Page{Total: len(resp.Rows)}
	for i := start; i < len(resp.Rows) && len(page.Entries) < limit; i++ {
		page.Entries = append(page.Entries, entry(resp.Rows[i].Key, resp.Rows[i].Value))
	}
	if end := start + len(page.Entries); end < len(resp.Rows) {
		page.More, page.Next = true, page.Entries[len(page.Entries)-1].KeyB64
	}
	return page, nil
}

// Put stores value under key (both as typed: see parseArg).
func (a *App) Put(key, value string) error {
	k, err := parseArg(key)
	if err != nil {
		return fmt.Errorf("key: %w", err)
	}
	v, err := parseArg(value)
	if err != nil {
		return fmt.Errorf("value: %w", err)
	}
	resp, err := a.exec("put", string(k), string(v))
	if err != nil {
		return err
	}
	return resp.Err()
}

// Delete removes the key given by its exact bytes (keyB64).
func (a *App) Delete(keyB64 string) error {
	k, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		return err
	}
	resp, err := a.exec("delete", string(k))
	if err != nil {
		return err
	}
	return resp.Err()
}

// ---- console --------------------------------------------------------------

// Line is one line of console output.
type Line struct {
	Text string `json:"text"`
	Kind string `json:"kind"` // "out", "ok", "err", "dim"
}

// ConsoleResult is the output of one console command.
type ConsoleResult struct {
	Lines  []Line `json:"lines"`
	InTx   bool   `json:"inTx"`
	Prompt string `json:"prompt"`
}

// reopenConsole gives the console its own connection to the panels' node
// (its transaction must not capture the data browser).
func (a *App) reopenConsole() {
	b, err := a.conn()
	a.mu.Lock()
	mode := a.mode
	a.mu.Unlock()
	a.cmu.Lock()
	defer a.cmu.Unlock()
	if a.console != nil && mode == "remote" {
		a.console.Close()
		a.console = nil
	}
	a.consoleTx = false
	if err != nil || mode != "remote" {
		return
	}
	if r, ok := b.(*remote); ok {
		if c, err := dialRemote(r.addr); err == nil {
			a.console, a.consoleAddr = c, r.addr
		}
	}
}

func (a *App) prompt() string {
	p := "basedb"
	if a.consoleAddr != "" {
		p += "@" + a.consoleAddr
	}
	if a.consoleTx {
		p += "(tx)"
	}
	return p + ">"
}

// Console runs one line as the terminal program would, and returns its
// output formatted the same way.
func (a *App) Console(line string) (res ConsoleResult) {
	a.cmu.Lock()
	defer a.cmu.Unlock()
	out := func(kind, format string, args ...any) {
		res.Lines = append(res.Lines, Line{Text: fmt.Sprintf(format, args...), Kind: kind})
	}
	defer func() { res.InTx, res.Prompt = a.consoleTx, a.prompt() }()

	line = strings.TrimSpace(line)
	if line == "" {
		return res
	}
	args, err := protocol.Tokenize(line)
	if err != nil {
		out("err", "error: %v", err)
		return res
	}
	if a.console == nil {
		out("err", "not connected")
		return res
	}
	if strings.EqualFold(args[0], "help") {
		for _, c := range server.Commands() {
			out("out", "%-32s %s", c.Usage(), c.Help)
		}
		return res
	}
	resp, err := a.console.Exec(args...)
	if err != nil {
		out("err", "error: %v", err)
		a.consoleTx = false
		return res
	}
	cmd := strings.ToLower(args[0])
	if resp.Status == protocol.StatusErr {
		out("err", "error: %s %s", resp.Code, resp.Message)
		if resp.Code == protocol.CodeDeadlock || resp.Code == protocol.CodeTxFailed || resp.Code == protocol.CodeClosed {
			a.consoleTx = false
		}
		return res
	}
	switch cmd {
	case "begin":
		a.consoleTx = true
	case "commit", "rollback":
		a.consoleTx = false
	}
	switch resp.Status {
	case protocol.StatusValue:
		out("out", "%s", protocol.Quote(resp.Value))
	case protocol.StatusNotFound:
		out("dim", "(not found)")
	default:
		switch cmd {
		case "scan", "prefix":
			for _, r := range resp.Rows {
				out("out", "%s → %s", protocol.Display(r.Key), protocol.Quote(r.Value))
			}
			out("dim", "(%s)", server.Plural(len(resp.Rows), "key"))
		case "count":
			out("out", "%s", resp.Message)
		case "stats":
			for _, r := range resp.Rows {
				out("out", "%-15s %s", r.Key, r.Value)
			}
		default:
			if resp.Message != "" {
				out("ok", "OK: %s", resp.Message)
			} else {
				out("ok", "OK")
			}
		}
	}
	return res
}

// ---- dashboard and cluster ------------------------------------------------

// Stats returns the panels' node's statistics as numbers.
func (a *App) Stats() (Stats, error) {
	resp, err := a.exec("stats")
	if err != nil {
		return Stats{}, err
	}
	if e := resp.Err(); e != nil {
		return Stats{}, e
	}
	return parseStats(resp), nil
}

// Nodes returns every node's state (empty unless connected to servers).
func (a *App) Nodes() []Node {
	a.mu.Lock()
	addrs, demo := append([]string(nil), a.addrs...), a.demo
	a.mu.Unlock()
	nodes := make([]Node, len(addrs))
	var wg sync.WaitGroup
	for i, addr := range addrs {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			n := Node{Addr: addr, Role: "down"}
			if demo != nil {
				n.ID = demo.idOf(addr)
			}
			r, err := a.statsConn(addr)
			if err == nil {
				var resp protocol.Response
				if resp, err = r.Exec("stats"); err == nil && resp.Err() == nil {
					n.Up, n.Role = true, "standalone"
					parseNode(&n, resp)
				}
			}
			if err != nil {
				n.Error = err.Error()
			}
			nodes[i] = n
		}(i, addr)
	}
	wg.Wait()
	return nodes
}

// statsConn: a separate connection per node for polling, so the polling
// never waits behind a long command of the panels.
func (a *App) statsConn(addr string) (*remote, error) {
	a.mu.Lock()
	key := "stats:" + addr
	r := a.conns[key]
	a.mu.Unlock()
	if r != nil {
		if _, err := r.Exec("ping"); err == nil {
			return r, nil
		}
		r.Close()
	}
	r, err := dialRemote(addr)
	if err != nil {
		return nil, fmt.Errorf("does not answer")
	}
	a.mu.Lock()
	if a.conns != nil {
		a.conns[key] = r
	}
	a.mu.Unlock()
	return r, nil
}

// NodeCommand runs an admin command (snapshot, ...) on one node.
func (a *App) NodeCommand(addr string, args []string) (string, error) {
	r, err := a.remoteAt(addr)
	if err != nil {
		return "", err
	}
	resp, err := r.Exec(args...)
	if err != nil {
		return "", err
	}
	if e := resp.Err(); e != nil {
		return "", e
	}
	return resp.Message, nil
}

// StopNode and StartNode stop and restart a node of the demo cluster.
func (a *App) StopNode(id string) error {
	return a.demoNode(id, func(c *demoCluster, dn *demoNode) error { c.stop(dn); return nil })
}

func (a *App) StartNode(id string) error {
	return a.demoNode(id, func(c *demoCluster, dn *demoNode) error { return c.start(dn) })
}

func (a *App) demoNode(id string, f func(*demoCluster, *demoNode) error) error {
	a.mu.Lock()
	c := a.demo
	a.mu.Unlock()
	if c == nil {
		return errors.New("only the demo cluster's nodes can be stopped from here")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	dn := c.find(id)
	if dn == nil {
		return fmt.Errorf("no node %s", id)
	}
	return f(c, dn)
}

// AddDemoNode starts a new, empty node in the demo cluster and asks the
// leader to add it: it receives a snapshot and the log, then takes part.
func (a *App) AddDemoNode() (string, error) {
	a.mu.Lock()
	c := a.demo
	a.mu.Unlock()
	if c == nil {
		return "", errors.New("start the demo cluster first")
	}
	leader := a.leaderAddr()
	if leader == "" {
		return "", errors.New("no leader right now")
	}
	c.mu.Lock()
	dn, err := c.newNode(fmt.Sprintf("n%d", len(c.nodes)+1), true)
	if err == nil {
		err = c.start(dn)
	}
	c.mu.Unlock()
	if err != nil {
		return "", err
	}
	if _, err := a.NodeCommand(leader, []string{"addnode", dn.id, dn.raftAddr}); err != nil {
		return "", err
	}
	a.mu.Lock()
	a.addrs = append(a.addrs, dn.clientAddr)
	a.where = strings.Join(a.addrs, ", ")
	a.mu.Unlock()
	return dn.id, nil
}

// ---- load -----------------------------------------------------------------

// StartLoad starts clients writers (on the leader in a cluster).
func (a *App) StartLoad(clients int) error {
	a.StopLoad()
	a.mu.Lock()
	mode, loc, dir := a.mode, a.loc, a.dir
	a.mu.Unlock()
	var open func() (backend, error)
	switch mode {
	case "local":
		open = func() (backend, error) { return &sessionBackend{sess: loc.session(dir)}, nil }
	case "remote":
		open = func() (backend, error) {
			b, err := a.conn()
			if err != nil {
				return nil, err
			}
			return dialRemote(b.(*remote).addr)
		}
	default:
		return errors.New("not connected")
	}
	g := startLoad(clients, open)
	a.mu.Lock()
	a.load = g
	a.mu.Unlock()
	return nil
}

func (a *App) StopLoad() {
	a.mu.Lock()
	g := a.load
	a.load = nil
	a.mu.Unlock()
	if g != nil {
		g.stop()
	}
}

func (a *App) Load() LoadInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.load.info()
}
