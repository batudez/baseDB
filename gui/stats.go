package main

import (
	"regexp"
	"strconv"
	"strings"

	"baseDB/internal/protocol"
)

// Stats is the stats command's answer as numbers, for the dashboard. Both
// a local database and a server answer stats with the same rows
// (server.StatsRows), so one parser serves both.
type Stats struct {
	Keys        int64   `json:"keys"`
	Height      int64   `json:"height"`
	Leaves      int64   `json:"leaves"`
	Internals   int64   `json:"internals"`
	PagesAlloc  int64   `json:"pagesAllocated"`
	PagesFree   int64   `json:"pagesFree"`
	PoolFrames  int64   `json:"poolFrames"`
	PoolHits    int64   `json:"poolHits"`
	PoolMisses  int64   `json:"poolMisses"`
	Evictions   int64   `json:"evictions"`
	PageWrites  int64   `json:"pageWrites"`
	LogBytes    float64 `json:"logBytes"`
	LocksGrant  int64   `json:"locksGranted"`
	LocksWaited int64   `json:"locksWaited"`
	Deadlocks   int64   `json:"deadlocks"`
	LocksHeld   int64   `json:"locksHeld"`
	Commits     int64   `json:"commits"`
	Fsyncs      int64   `json:"fsyncs"`

	Rows [][2]string `json:"rows"` // every row, as text, for the details table
}

var (
	reNum  = regexp.MustCompile(`(\d+)`)
	reSize = regexp.MustCompile(`([\d.]+) (B|KiB|MiB|GiB)`)
)

// num returns the number just before word in s ("398 hits" → 398), or 0.
func num(s, word string) int64 {
	re := regexp.MustCompile(`(\d+) ` + regexp.QuoteMeta(word))
	m := re.FindStringSubmatch(s)
	if m == nil {
		return 0
	}
	v, _ := strconv.ParseInt(m[1], 10, 64)
	return v
}

func first(s string) int64 {
	m := reNum.FindString(s)
	v, _ := strconv.ParseInt(m, 10, 64)
	return v
}

func size(s string) float64 {
	m := reSize.FindStringSubmatch(s)
	if m == nil {
		return 0
	}
	v, _ := strconv.ParseFloat(m[1], 64)
	switch m[2] {
	case "KiB":
		v *= 1 << 10
	case "MiB":
		v *= 1 << 20
	case "GiB":
		v *= 1 << 30
	}
	return v
}

func parseStats(resp protocol.Response) Stats {
	var st Stats
	for _, r := range resp.Rows {
		k, v := string(r.Key), string(r.Value)
		st.Rows = append(st.Rows, [2]string{k, v})
		switch k {
		case "keys":
			st.Keys = first(v)
		case "tree":
			st.Height = num(v, "")
			if h := regexp.MustCompile(`height (\d+)`).FindStringSubmatch(v); h != nil {
				st.Height, _ = strconv.ParseInt(h[1], 10, 64)
			}
			st.Leaves = num(v, "lea")
			st.Internals = num(v, "internal")
		case "pages":
			st.PagesAlloc = num(v, "allocated")
			st.PagesFree = num(v, "free")
		case "buffer pool":
			st.PoolFrames = num(v, "frames")
			st.PoolHits = num(v, "hits")
			st.PoolMisses = num(v, "misses")
			st.Evictions = num(v, "evictions")
			st.PageWrites = num(v, "page writes")
		case "log":
			st.LogBytes = size(strings.SplitN(v, "(", 2)[0])
		case "locks":
			st.LocksGrant = num(v, "granted")
			st.LocksWaited = num(v, "waited")
			st.Deadlocks = num(v, "deadlocks")
			st.LocksHeld = num(v, "held")
		case "commits":
			st.Commits = num(v, "commits")
			st.Fsyncs = num(v, "fsyncs")
		}
	}
	return st
}

// Node is one cluster node's state, from the replication rows of its stats.
type Node struct {
	ID        string `json:"id"`
	Addr      string `json:"addr"`
	Up        bool   `json:"up"`
	Role      string `json:"role"` // leader, follower, candidate, (down)
	Leader    string `json:"leader"`
	Term      int64  `json:"term"`
	Applied   int64  `json:"applied"`
	Lag       int64  `json:"lag"`
	LogFirst  int64  `json:"logFirst"`
	LogLast   int64  `json:"logLast"`
	Snapshot  int64  `json:"snapshot"`
	Contact   string `json:"contact"`
	Members   string `json:"members"`
	Keys      int64  `json:"keys"`
	Error     string `json:"error"`
	Clustered bool   `json:"clustered"`
}

var (
	reNode   = regexp.MustCompile(`^node (\S+), (\w+)`)
	reLeader = regexp.MustCompile(`leader is (\S+)`)
	reTerm   = regexp.MustCompile(`term (\d+)`)
	reLog    = regexp.MustCompile(`entries (\d+) to (\d+)`)
	reApply  = regexp.MustCompile(`entry (\d+), (\d+) behind`)
)

// parseNode fills n from the stats rows of that node.
func parseNode(n *Node, resp protocol.Response) {
	for _, r := range resp.Rows {
		k, v := string(r.Key), string(r.Value)
		switch k {
		case "keys":
			n.Keys = first(v)
		case "replication":
			n.Clustered = true
			if m := reNode.FindStringSubmatch(v); m != nil {
				n.ID, n.Role = m[1], m[2]
			}
			if m := reLeader.FindStringSubmatch(v); m != nil {
				n.Leader = m[1]
			}
			if n.Role == "leader" {
				n.Leader = n.ID
			}
			if m := reTerm.FindStringSubmatch(v); m != nil {
				n.Term, _ = strconv.ParseInt(m[1], 10, 64)
			}
		case "cluster":
			n.Members = v
		case "raft log":
			if m := reLog.FindStringSubmatch(v); m != nil {
				n.LogFirst, _ = strconv.ParseInt(m[1], 10, 64)
				n.LogLast, _ = strconv.ParseInt(m[2], 10, 64)
			}
		case "snapshot":
			n.Snapshot = first(v)
		case "applied here":
			if m := reApply.FindStringSubmatch(v); m != nil {
				n.Applied, _ = strconv.ParseInt(m[1], 10, 64)
				n.Lag, _ = strconv.ParseInt(m[2], 10, 64)
			}
		case "leader contact":
			n.Contact = strings.TrimSuffix(v, " ago")
		case "FAILED":
			n.Error = v
		}
	}
}
