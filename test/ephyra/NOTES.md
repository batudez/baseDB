# Property-based tests of baseDB with ephyra

A Rust crate (ephyra is a Rust library) that starts a real `basedb -serve` process per test
case and drives it over the TCP text protocol, so every layer is under test: protocol,
server, session, transactions, B+ tree, buffer pool, WAL, recovery.

## What "correct" means, and where it comes from

| # | Property | Oracle | Source of the expected behaviour |
|---|---|---|---|
| P1 | Any sequence of `put`, `get`, `delete`, `scan [start] [end]`, `prefix`, `count`, `checkpoint` by one client answers exactly like a sorted map of byte strings. Keys over 256 bytes or values over 1,024 bytes get `ERR TOOLARGE` and change nothing. | reference model (`BTreeMap<Vec<u8>, Vec<u8>>`) | README "Commands" table and "Limits"; `internal/server/session.go`; `internal/protocol` ("Keys and values are always quoted ... so they can contain anything") |
| P2 | After any sequence of acknowledged writes, killing the server process (no clean shutdown) and starting it again loses nothing and invents nothing. | reference model after a hard kill | README "Guarantees": "Durable: when put or delete prints OK, the change is in the write-ahead log and fsynced, so it survives a crash" |
| P3 | Inside `begin` … `commit`/`rollback`, reads see the transaction's own writes over the committed data; `commit` applies all of them, `rollback` or a disconnect none; across a crash a committed transaction is all there. | model with a write overlay | README "Transactions": "All or nothing", "rollback discards them, and so does exit with a transaction still open" |
| P4 | After every step, `verify` succeeds and `count` equals the number of keys. | invariant | `verify` command: "check the B+ tree and the free list for consistency" |
| P5 | Concurrent clients with transactions keep a conserved total (bank transfers) and never lose an acknowledged write. | invariant | README "Isolated: transactions are serializable (strict two-phase locking)" |
| P6 | Unquoted arguments are stored exactly as sent; any non-blank request line gets exactly one well-formed answer and the connection keeps working. | round trip; crash | `protocol.Tokenize`: "Outside quotes, arguments are ... taken literally" |
| P7 | Readers without a transaction, during splits and frees, only see values that were written for their key, in sorted order; no lock is held once every client is gone; acknowledged writes survive a kill (also during a checkpoint). | invariant | README "Durable", "Many clients"; week 10 (`docs/ARCHITECTURE.md` §10) |
| P8 | A client over `-max-conns` reads `ERR BUSY`. | doc sentence | `server.Options.MaxConns`: "One more gets "ERR BUSY" and is disconnected." |

Files: P1/P2/P4 `tests/model.rs`, P3 `tests/txn_model.rs`, P5 `tests/bank.rs`, P6
`tests/protocol.rs`, P7 `tests/concurrent.rs`, P1 with only big cells `tests/big_cells.rs`, P8
`tests/max_conns.rs`. Results: FINDINGS.md.

## Running

From PowerShell or Git Bash, with Go and Rust (GNU target) on the machine:

```
cd test/ephyra
cargo test --release                       # every property, short runs
cargo test --release --test found_bugs     # the reproducers of the bugs found
sh long-run.sh > long-run.log 2>&1         # long runs, two seeds
```

`EPHYRA_SEED`, `EPHYRA_TESTS`, `EPHYRA_FAILURES`, `EPHYRA_REPLAY` work as in ephyra's README.

## Not bugs (decided before testing)

- `scan a ""`: the bounds are literal, `[start, end)`, so an empty end gives no keys.
- A transaction that writes more than 1,000 distinct keys fails with `ERR TOOLARGE`.
- An empty key is a valid key (nothing in the docs forbids it; `page.EncodeCell` accepts it).
