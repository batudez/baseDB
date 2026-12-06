# baseDB desktop app

A desktop app for baseDB, built with [Wails](https://wails.io) (Go backend,
web frontend in the system's WebView2). It is a separate Go module
(`baseDB/gui`) that uses the database through the same `engine`, `server`
and `client` packages as the terminal program.

## Views

| View | What it does |
|---|---|
| **Connect** | Create a new database in an empty folder, open an existing one, connect to a server or a cluster (addresses separated by commas), or start a **demo cluster**: 3 Raft nodes running inside the app, in a temporary folder. |
| **Data** | Browse the keys (prefix search, 100 at a time), add a key, edit a value, delete a key. Binary keys and values appear quoted with the terminal's escapes (`"\x00\xff"`) and are edited the same way. |
| **Console** | The terminal program's commands with the same output, including transactions (`begin` … `commit`). `help` lists the commands; ↑ ↓ go through the history. |
| **Dashboard** | Polled every second: commits per second, commits per fsync (group commit), buffer pool hit ratio, log size, plus tiles and every `stats` row. A load generator writes from 1–64 clients so the charts have something to show. |
| **Cluster** | One card per node: role (leader / follower / down), term, applied index, lag, kept log range, snapshot index. On the demo cluster, nodes can be stopped and restarted (to watch a failover) and a fourth node can be added (it catches up from a snapshot). "Panels use" pins the Data, Console and Dashboard views to one node; by default they follow the leader. |

## How it works

- **Local folder:** the app opens the database in-process (`engine.Open`)
  and runs every command through a `server.Session`, the same code the
  server uses for a connection. The folder is locked as usual, so a
  `basedb` process cannot open it at the same time.
- **Server / cluster:** one `client.Client` connection per node, plus a
  separate connection per node for polling `stats`, so polling never waits
  behind a long command. Writes go to the leader. After `ERR READONLY` or a
  dropped connection, the app looks up the new leader and retries once.
- **Console:** has its own session. An open transaction in the console is
  not visible to the Data view until it commits, just like two terminal
  clients.

## Develop and build

Requires Go 1.23+, Node.js and the Wails CLI
(`go install github.com/wailsapp/wails/v2/cmd/wails@v2.12.0`).

```
cd gui
wails dev        # live development, with hot reload
wails build      # build/bin/baseDB.exe
go test ./...    # the app's logic without a window (local database, demo cluster failover)
```

Source: `app.go` (the methods the window calls), `backend.go` (local or
remote), `cluster.go` (the demo cluster), `load.go` (load generator),
`stats.go` (parsing `stats`), `frontend/index.html` and `frontend/src/`
(the window; plain JavaScript, charts drawn on canvas).
