//! P1, P2, P4 (NOTES.md): one client runs a sequence of commands against a
//! real server; after each one the answer must match a sorted map, and the
//! sequence may kill the server hard and start it again.

use std::collections::BTreeMap;

use basedb_ephyra::{Resp, Server, TempDir};
use ephyra::prelude::*;
use ephyra::{Arbitrary, gens};

const MAX_KEY: usize = 256; // README "Limits"
const MAX_VALUE: usize = 1024;

/// Keys: short ones from a small alphabet (so operations meet), tricky
/// bytes (quotes, escapes, NUL, 0xff, invalid UTF-8), any bytes, and
/// lengths around the limit.
pub fn key_bytes(g: &mut Source) -> Vec<u8> {
    match *g.weighted(&[(8, 0u8), (3, 1), (2, 2), (1, 3)]) {
        0 => (0..g.int(0usize..=3)).map(|_| *g.pick(b"abc")).collect(),
        1 => (0..g.int(0usize..=5))
            .map(|_| *g.pick(&[0u8, 0xff, b'"', b'\\', b' ', b'\n', b'\t', b'\r', b'a', 0x7f, 0xc3, 0xa7, 0x80]))
            .collect(),
        2 => (0..g.int(0usize..=12)).map(|_| g.int(0u8..=255)).collect(),
        _ => {
            let n = *g.pick(&[MAX_KEY - 1, MAX_KEY, MAX_KEY + 1]);
            let mut k = vec![b'k'; n];
            *k.last_mut().unwrap() = *g.pick(b"abc");
            k
        }
    }
}

/// Values: mostly small, sometimes empty, binary, or around the limit.
pub fn value_bytes(g: &mut Source) -> Vec<u8> {
    match *g.weighted(&[(8, 0u8), (2, 1), (1, 2)]) {
        0 => (0..g.int(0usize..=8)).map(|_| *g.pick(b"xyz")).collect(),
        1 => (0..g.int(0usize..=40)).map(|_| g.int(0u8..=255)).collect(),
        _ => vec![b'v'; *g.pick(&[MAX_VALUE - 1, MAX_VALUE, MAX_VALUE + 1])],
    }
}

/// Smaller byte strings: drop one byte, or turn a byte into 'a'.
#[ephyra::shrinker]
fn shrink_bytes(b: &Vec<u8>) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    if !b.is_empty() {
        out.push(Vec::new());
    }
    for i in 0..b.len() {
        let mut c = b.clone();
        c.remove(i);
        out.push(c);
    }
    for i in 0..b.len() {
        if b[i] != b'a' {
            let mut c = b.clone();
            c[i] = b'a';
            out.push(c);
        }
    }
    out
}

#[ephyra::generator]
pub fn keys() -> impl Gen<Value = Vec<u8>> {
    key_bytes.with_shrink(shrink_bytes)
}
#[ephyra::generator]
pub fn values() -> impl Gen<Value = Vec<u8>> {
    value_bytes.with_shrink(shrink_bytes)
}

#[derive(Clone, Debug, Arbitrary)]
pub enum Op {
    Verify,
    Get(#[ephyra(gen = keys())] Vec<u8>),
    Put(#[ephyra(gen = keys())] Vec<u8>, #[ephyra(gen = values())] Vec<u8>),
    Delete(#[ephyra(gen = keys())] Vec<u8>),
    Scan(#[ephyra(gen = gens::option(keys()))] Option<Vec<u8>>, #[ephyra(gen = gens::option(keys()))] Option<Vec<u8>>),
    Prefix(#[ephyra(gen = keys())] Vec<u8>),
    Count(#[ephyra(gen = gens::option(keys()))] Option<Vec<u8>>, #[ephyra(gen = gens::option(keys()))] Option<Vec<u8>>),
    Checkpoint,
    /// Kill the server process hard and start it again on the same directory.
    Crash,
}

fn ops() -> impl Gen<Value = Vec<Op>> {
    gens::vec(ephyra::any::<Op>()).len(0..=40)
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// The model's answer to a scan of [start, end): bounds are literal,
/// None means unbounded (session.go bounds, iterator end check).
fn range(m: &Model, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
    m.iter()
        .filter(|(k, _)| start.is_none_or(|s| k.as_slice() >= s) && end.is_none_or(|e| k.as_slice() < e))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Scan arguments: a missing start with an end present is sent as "" (the
/// only way to give an end alone); "" as start means "from the first key".
fn bound_args<'a>(start: &'a Option<Vec<u8>>, end: &'a Option<Vec<u8>>) -> Vec<&'a [u8]> {
    match (start, end) {
        (None, None) => vec![],
        (Some(s), None) => vec![s],
        (s, Some(e)) => vec![s.as_deref().unwrap_or(b""), e],
    }
}

fn ok_rows(r: Resp, what: &str) -> (String, Vec<(Vec<u8>, Vec<u8>)>) {
    match r {
        Resp::Ok { msg, rows } => (msg, rows),
        other => panic!("{what}: expected OK, got {other:?}"),
    }
}

#[ephyra::test(gen = ops(), tests = 150)]
fn behaves_like_a_sorted_map(ops: Vec<Op>) {
    let dir = TempDir::new();
    let mut server = Server::start(&dir.0);
    let mut c = server.connect();
    let mut m = Model::new();

    for (i, op) in ops.iter().enumerate() {
        let step = format!("step {i}: {op:?}");
        match op {
            Op::Put(k, v) => {
                let r = c.cmd("put", &[k, v]);
                if k.len() > MAX_KEY || v.len() > MAX_VALUE {
                    assert!(matches!(&r, Resp::Err { code, .. } if code == "TOOLARGE"), "{step}: over the limit, got {r:?}");
                } else {
                    assert_eq!(r, Resp::Ok { msg: String::new(), rows: vec![] }, "{step}");
                    m.insert(k.clone(), v.clone());
                }
            }
            Op::Get(k) => {
                let want = m.get(k).map_or(Resp::NotFound, |v| Resp::Value(v.clone()));
                assert_eq!(c.cmd("get", &[k]), want, "{step}");
            }
            Op::Delete(k) => {
                let r = c.cmd("delete", &[k]);
                if k.len() > MAX_KEY {
                    // Never stored: either answer is fine, as long as nothing changes.
                    assert!(matches!(&r, Resp::NotFound) || matches!(&r, Resp::Err { code, .. } if code == "TOOLARGE"), "{step}: {r:?}");
                } else if m.remove(k).is_some() {
                    assert_eq!(r, Resp::Ok { msg: String::new(), rows: vec![] }, "{step}");
                } else {
                    assert_eq!(r, Resp::NotFound, "{step}");
                }
            }
            Op::Scan(s, e) => {
                let want = range(&m, s.as_deref(), e.as_deref());
                let (msg, rows) = ok_rows(c.cmd("scan", &bound_args(s, e)), &step);
                assert_eq!(rows, want, "{step}: rows");
                assert_eq!(msg, want.len().to_string(), "{step}: count message");
            }
            Op::Count(s, e) => {
                let want = range(&m, s.as_deref(), e.as_deref()).len();
                let (msg, rows) = ok_rows(c.cmd("count", &bound_args(s, e)), &step);
                assert!(rows.is_empty(), "{step}: count returned rows");
                assert_eq!(msg, want.to_string(), "{step}");
            }
            Op::Prefix(p) => {
                let want: Vec<_> = m.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect();
                let (msg, rows) = ok_rows(c.cmd("prefix", &[p]), &step);
                assert_eq!(rows, want, "{step}: rows");
                assert_eq!(msg, want.len().to_string(), "{step}: count message");
            }
            Op::Checkpoint => {
                ok_rows(c.cmd("checkpoint", &[]), &step);
            }
            Op::Verify => {
                let (msg, _) = ok_rows(c.cmd("verify", &[]), &step);
                let keys = format!("({} key", m.len());
                assert!(msg.contains(&keys), "{step}: verify says {msg:?}, model has {} keys", m.len());
            }
            Op::Crash => {
                drop(c);
                server.kill();
                server = Server::start(&dir.0);
                c = server.connect();
            }
        }
    }

    // Everything acknowledged is there, nothing else, also after a crash.
    let (_, rows) = ok_rows(c.cmd("scan", &[]), "final scan");
    assert_eq!(rows, range(&m, None, None), "final scan");
    drop(c);
    server.kill();
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    let (_, rows) = ok_rows(c.cmd("scan", &[]), "scan after the final crash");
    assert_eq!(rows, range(&m, None, None), "scan after the final crash");
    ok_rows(c.cmd("verify", &[]), "verify after the final crash");
}
