# Findings

Tested: baseDB at commit `11520cc` plus the uncommitted week-10 changes (the code of both
bugs is the same at `11520cc`). Windows 10, Go 1.23.0, ephyra 0.0.1, Rust 1.99.1.
Reproducers: `tests/found_bugs.rs` (`cargo test --release --test found_bugs`).

## Bug 1: unquoted arguments lose trailing Unicode whitespace

**Verdict: real bug.** Severity: low; data is changed without an error.

**Expected** (`internal/protocol/quote.go`, `Tokenize`): "Outside quotes, arguments are
separated by spaces and tabs and taken literally."

**Actual:** the server trims every kind of whitespace at both ends of a line before it is
tokenized, so an unquoted last argument loses a trailing form feed, vertical tab, NEL (U+0085),
no-break space (U+00A0), ideographic space (U+3000), and so on. Spaces and tabs separate arguments
anyway, and a final `\r` is stripped on purpose (telnet's `\r\n`), so those are not affected.

**Minimal input** (ephyra shrank it from `put "\x7f\xc2-1c\x0c" "-t\xe3-\x0c\x80\xc2\x85"`):

```
put <0x0c> <0x80 0xc2 0x85>          one line, arguments unquoted, then \n
scan                                  → ROW "\x0c" "\x80"      want "\x80\xc2\x85"
```

Everyday form: `put name Batuhan<U+00A0>` stores `Batuhan`.

**Where:** `internal/server/server.go:212` (`line = strings.TrimSpace(line)`), and the same line
in the terminal program, `cmd/basedb/main.go:202` (script and interactive mode):

```
printf 'put name Batuhan\xc2\xa0\n' | basedb -dir x   →  basedb -dir x scan  →  name → "Batuhan"
```

**Fix idea (not applied):** skip a line only if it is blank in the tokenizer's own terms
(`strings.Trim(line, " \t") == ""`), and let `Tokenize` split it, so no other bytes are trimmed.

**Tests:** `bug1_trailing_nel_is_kept`, `bug1_trailing_no_break_space_is_kept`,
`bug1_trailing_form_feed_is_kept`; property `unquoted_arguments_are_taken_literally`
(`tests/protocol.rs`), which failed on its second input.

## Bug 2: a client over the connection limit does not read `ERR BUSY`

**Verdict: real bug** (seen on Windows; the cause applies to TCP in general). Severity: low;
the client is refused either way, but without the promised message.

**Expected** (`internal/server/server.go`, `Options.MaxConns`): "One more gets "ERR BUSY" and
is disconnected." README flags table: `-max-conns`, "clients served at once".

**Actual:** the server writes `ERR BUSY` and closes the socket at once. If the client sends
anything after that close, the closed socket answers with a reset (RST), and the reset
discards the `ERR BUSY` that was waiting, unread, in the client's buffer. The client gets
"connection aborted" (Windows error 10053) instead.

**Minimal input** (ephyra shrank it from 3 allowed and 2 extra clients):

```
basedb -dir x -serve 127.0.0.1:0 -max-conns 1
client A: connect, ping → OK PONG
client B: connect, wait 50 ms, ping → connection aborted (os error 10053)   want: ERR BUSY
```

It fails every time with the wait. Without it, the client's command usually reaches the
server before the close and gets `ERR BUSY`: that race is why the Go test `TestMaxConns` fails
only sometimes (14 of 50 runs, measured earlier). A telnet user over the limit is the
everyday case: they connect, then type.

**Fix idea (not applied):** after writing `ERR BUSY`, close only the sending side
(`CloseWrite`), read and discard what the client sends for a short time, then close
("lingering close").

**Tests:** `bug2_over_the_limit_client_reads_err_busy_after_a_wait` (fails),
`over_the_limit_client_sending_at_once_reads_err_busy` (passes; guards the usual case);
property `a_client_over_the_limit_reads_err_busy` (`tests/max_conns.rs`), which failed on its
first input.

## What was tested and found nothing

| Property | File | Cases run |
|---|---|---|
| One client vs a sorted map (put/get/delete/scan/prefix/count, limits, checkpoints, hard kills) | `model.rs` | 3,150 |
| Transactions vs a map with a write overlay (commit, rollback, disconnect, 1,000-write limit, bulk fills and clears, hard kills) | `txn_model.rs` | 2,520 |
| Concurrent bank transfers with deadlock retries, audits inside transactions, hard kills at random times | `bank.rs` | 1,060 |
| Any junk request line gets one answer, and the connection survives | `protocol.rs` | 4,300 |
| Readers without a transaction during splits and frees; lock leaks; kills during checkpoints | `concurrent.rs` | 1,060 |
| Only 200–256 byte keys and big values: internal splits, trees of height 3 in about 30% of cases, root growth and shrink | `big_cells.rs` | 1,560 |

No wrong answer, lost or invented write, torn value, broken transaction, lock leak or
consistency error was found in the storage engine, transactions or recovery.
