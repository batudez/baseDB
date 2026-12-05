//! Plain tests for the bugs the properties found, each with the minimal
//! input (FINDINGS.md). They fail on the code as found and must pass once
//! the bug is fixed.

use basedb_ephyra::{Resp, Server, TempDir};

/// Sends `put <k> <v>` unquoted and returns the stored pairs.
fn put_unquoted_and_scan(k: &[u8], v: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let dir = TempDir::new();
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    let mut line = b"put ".to_vec();
    line.extend(k);
    line.push(b' ');
    line.extend(v);
    let r = c.raw(&line).unwrap();
    assert!(matches!(r, Resp::Ok { .. }), "put: {r:?}");
    match c.cmd("scan", &[]) {
        Resp::Ok { rows, .. } => rows,
        r => panic!("scan: {r:?}"),
    }
}

/// Bug 1, as ephyra shrank it: a trailing U+0085 (NEL) is cut off.
#[test]
fn bug1_trailing_nel_is_kept() {
    let v = b"\x80\xc2\x85".to_vec();
    assert_eq!(put_unquoted_and_scan(b"\x0c", &v), vec![(b"\x0c".to_vec(), v)]);
}

/// Bug 1, everyday form: a value ending in a no-break space (U+00A0), as
/// text copied from a web page often does.
#[test]
fn bug1_trailing_no_break_space_is_kept() {
    let v = "Batuhan\u{a0}".as_bytes().to_vec();
    assert_eq!(put_unquoted_and_scan(b"name", &v), vec![(b"name".to_vec(), v)]);
}

/// Bug 1, ASCII form: a trailing form feed.
#[test]
fn bug1_trailing_form_feed_is_kept() {
    let v = b"page\x0c".to_vec();
    assert_eq!(put_unquoted_and_scan(b"k", &v), vec![(b"k".to_vec(), v)]);
}

/// Bug 2: a client over -max-conns does not read "ERR BUSY": the server
/// closes at once, the client's command then draws a reset (RST) from the
/// closed socket, and the reset discards the unread ERR BUSY. Ephyra's
/// shrunk case: limit 1, one extra client that sends its command after a
/// short wait.
fn busy_answer(wait_first: bool) -> Result<basedb_ephyra::Resp, String> {
    let dir = TempDir::new();
    let server = Server::start_with(&dir.0, &["-max-conns", "1"]);
    let mut inside = server.connect();
    assert!(matches!(inside.cmd("ping", &[]), Resp::Ok { .. }));
    let mut extra = server.connect();
    if wait_first {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    extra.try_cmd("ping", &[])
}

fn is_busy(r: &Result<Resp, String>) -> bool {
    matches!(r, Ok(Resp::Err { code, .. }) if code == "BUSY")
}

/// Fails every time on Windows. (Sending at once usually wins the race
/// against the close and gets ERR BUSY; that is why the Go test
/// TestMaxConns fails only sometimes.)
#[test]
fn bug2_over_the_limit_client_reads_err_busy_after_a_wait() {
    let r = busy_answer(true);
    assert!(is_busy(&r), "want ERR BUSY, got {r:?}");
}

/// The race-free part of the same check, which passes: kept so that a fix
/// for the wait case is seen not to break the usual one.
#[test]
fn over_the_limit_client_sending_at_once_reads_err_busy() {
    for _ in 0..5 {
        let r = busy_answer(false);
        assert!(is_busy(&r), "want ERR BUSY, got {r:?}");
    }
}
