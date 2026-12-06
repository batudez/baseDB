package main

import (
	"strings"
	"testing"
	"time"
)

// The window calls these methods; testing them directly checks the app's
// logic without a window.

func TestLocalDatabase(t *testing.T) {
	a := NewApp()
	defer a.Disconnect()
	dir := t.TempDir() + "/db"
	if _, err := a.CreateDatabase(dir); err != nil {
		t.Fatal(err)
	}
	if err := a.Put("user:1", "Batuhan"); err != nil {
		t.Fatal(err)
	}
	if err := a.Put(`"bin\x00key"`, `"tab\there"`); err != nil {
		t.Fatal(err)
	}
	p, err := a.Browse("", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 2 || p.Entries[1].Key != "user:1" || p.Entries[1].Value != "Batuhan" {
		t.Fatalf("browse: %+v", p)
	}
	if bin := p.Entries[0]; !bin.KeyBinary || bin.Key != `"bin\x00key"` || bin.Value != `"tab\there"` {
		t.Fatalf("binary entry shown as %+v", bin)
	}
	// Paging: one per page.
	p1, _ := a.Browse("", "", 1)
	p2, _ := a.Browse("", p1.Next, 1)
	if !p1.More || len(p2.Entries) != 1 || p2.Entries[0].Key != "user:1" || p2.More {
		t.Fatalf("paging: %+v then %+v", p1, p2)
	}
	if err := a.Delete(p.Entries[0].KeyB64); err != nil {
		t.Fatal(err)
	}

	// The console: same output as the terminal program, with transactions.
	out := func(line string) string {
		r := a.Console(line)
		var s []string
		for _, l := range r.Lines {
			s = append(s, l.Text)
		}
		return strings.Join(s, "\n")
	}
	if got := out("get user:1"); got != `"Batuhan"` {
		t.Fatalf("get: %q", got)
	}
	if r := a.Console("begin"); !r.InTx || r.Prompt != "basedb(tx)>" {
		t.Fatalf("begin: %+v", r)
	}
	out("put user:2 Ayşe")
	// The browser does not see the console's open transaction.
	if p, _ := a.Browse("user:", "", 10); p.Total != 1 {
		t.Fatalf("an uncommitted write is visible to the browser: %+v", p)
	}
	if got := out("commit"); got != "OK: committed 1 write" {
		t.Fatalf("commit: %q", got)
	}
	if got := out("scan"); !strings.Contains(got, `user:2 → "Ayşe"`) || !strings.Contains(got, "(2 keys)") {
		t.Fatalf("scan: %q", got)
	}
	if got := out("put"); !strings.HasPrefix(got, "error: USAGE") {
		t.Fatalf("bad command: %q", got)
	}
	st, err := a.Stats()
	if err != nil || st.Keys != 2 || st.Commits == 0 || st.PoolFrames == 0 {
		t.Fatalf("stats: %+v %v", st, err)
	}

	// Load: writes go on until stopped.
	if err := a.StartLoad(2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if li := a.Load(); !li.Running || li.Ops == 0 {
		t.Fatalf("load: %+v", li)
	}
	a.StopLoad()

	// Create refuses a folder that already holds a database; Open accepts it.
	a.Disconnect()
	if _, err := a.CreateDatabase(dir); err == nil {
		t.Fatal("create over an existing database")
	}
	if _, err := a.OpenDatabase(dir); err != nil {
		t.Fatal(err)
	}
}

func leaderOf(t *testing.T, a *App) Node {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range a.Nodes() {
			if n.Up && n.Role == "leader" {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader")
	return Node{}
}

func TestDemoClusterFailover(t *testing.T) {
	a := NewApp()
	defer a.Disconnect()
	info, err := a.StartDemoCluster()
	if err != nil {
		t.Fatal(err)
	}
	if !info.Cluster || len(info.Nodes) != 3 {
		t.Fatalf("info: %+v", info)
	}
	l := leaderOf(t, a)
	if err := a.Put("before", "failover"); err != nil {
		t.Fatal(err)
	}
	if err := a.StartLoad(4); err != nil {
		t.Fatal(err)
	}

	if err := a.StopNode(l.ID); err != nil {
		t.Fatal(err)
	}
	var nl Node
	for nl.ID == "" || nl.ID == l.ID {
		nl = leaderOf(t, a)
	}
	// The panels follow the new leader: writes work again.
	var perr error
	for i := 0; i < 100; i++ {
		if perr = a.Put("after", "failover"); perr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if perr != nil {
		t.Fatalf("write after the failover: %v", perr)
	}
	if err := a.StartNode(l.ID); err != nil {
		t.Fatal(err)
	}
	ops := a.Load().Ops
	time.Sleep(500 * time.Millisecond)
	if a.Load().Ops <= ops {
		t.Fatalf("the load stopped after the failover: %+v", a.Load())
	}
	a.StopLoad()

	// A fourth node joins and catches up.
	id, err := a.AddDemoNode()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		var n4 Node
		var leader Node
		for _, n := range a.Nodes() {
			if n.ID == id {
				n4 = n
			}
			if n.Role == "leader" {
				leader = n
			}
		}
		if n4.Up && n4.Role == "follower" && n4.Applied == leader.Applied && n4.Keys == leader.Keys {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not catch up: %+v vs leader %+v", id, n4, leader)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
