//! P1–P4 with transactions and a bigger tree (NOTES.md). One client; the
//! model is the committed map plus, inside `begin`, an overlay of the
//! transaction's writes (Some = put, None = delete). Fill and Clear write
//! many keys with big values, so leaves split, empty out and are freed, and
//! the root grows and shrinks.

use std::collections::BTreeMap;

use basedb_ephyra::{Client, Resp, Server, TempDir};
use ephyra::prelude::*;
use ephyra::{Arbitrary, gens};

const MAX_KEY: usize = 256;
const MAX_VALUE: usize = 1024;
const MAX_TX_WRITES: usize = 1000; // engine.MaxTxnWrites, README "Limits"

pub fn key_bytes(g: &mut Source) -> Vec<u8> {
    match *g.weighted(&[(8, 0u8), (3, 1), (2, 2)]) {
        0 => (0..g.int(0usize..=3)).map(|_| *g.pick(b"abc")).collect(),
        1 => (0..g.int(0usize..=4)).map(|_| *g.pick(&[0u8, 0xff, b'"', b'\\', b' ', b'\n', b'a', 0x80])).collect(),
        _ => (0..g.int(0usize..=10)).map(|_| g.int(0u8..=255)).collect(),
    }
}

pub fn value_bytes(g: &mut Source) -> Vec<u8> {
    match *g.weighted(&[(6, 0u8), (2, 1), (1, 2)]) {
        0 => (0..g.int(0usize..=8)).map(|_| *g.pick(b"xyz")).collect(),
        1 => (0..g.int(0usize..=40)).map(|_| g.int(0u8..=255)).collect(),
        _ => vec![b'v'; *g.pick(&[MAX_VALUE - 1, MAX_VALUE, MAX_VALUE + 1])],
    }
}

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
    Begin,
    Commit,
    Rollback,
    /// Close the connection and open a new one (an open transaction is rolled back).
    Reconnect,
    /// Put keys prefix+"#"+000..n with values of vsize bytes.
    Fill(
        #[ephyra(gen = gens::pick_from(vec![b'a', b'b', b'm', b'z']))] u8,
        #[ephyra(gen = gens::int(1usize..=120))] usize,
        #[ephyra(gen = gens::pick_from(vec![10usize, 300, 1000]))] usize,
    ),
    /// Delete every key that starts with prefix (as the client currently sees them).
    Clear(#[ephyra(gen = gens::pick_from(vec![b'a', b'b', b'm', b'z']))] u8),
    Checkpoint,
    Crash,
}

#[ephyra::generator]
pub fn ops() -> impl Gen<Value = Vec<Op>> {
    gens::vec(ephyra::any::<Op>()).len(0..=40)
}

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Default)]
struct Model {
    committed: Map,
    tx: Option<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
}

impl Model {
    /// The data as the client sees it now: committed, with its own writes over it.
    fn visible(&self) -> Map {
        let mut m = self.committed.clone();
        if let Some(tx) = &self.tx {
            for (k, v) in tx {
                match v {
                    Some(v) => m.insert(k.clone(), v.clone()),
                    None => m.remove(k),
                };
            }
        }
        m
    }
    fn write(&mut self, k: &[u8], v: Option<Vec<u8>>) {
        match &mut self.tx {
            Some(tx) => {
                tx.insert(k.to_vec(), v);
            }
            None => match v {
                Some(v) => {
                    self.committed.insert(k.to_vec(), v);
                }
                None => {
                    self.committed.remove(k);
                }
            },
        }
    }
    /// A put of a new key in a transaction that already wrote the maximum fails.
    fn tx_full(&self, k: &[u8]) -> bool {
        self.tx.as_ref().is_some_and(|tx| tx.len() >= MAX_TX_WRITES && !tx.contains_key(k))
    }
}

fn ok(r: &Resp) -> bool {
    matches!(r, Resp::Ok { .. })
}
fn err(r: &Resp, c: &str) -> bool {
    matches!(r, Resp::Err { code, .. } if code == c)
}

fn put(c: &mut Client, m: &mut Model, k: &[u8], v: &[u8], step: &str) {
    let r = c.cmd("put", &[k, v]);
    if k.len() > MAX_KEY || v.len() > MAX_VALUE || m.tx_full(k) {
        assert!(err(&r, "TOOLARGE"), "{step}: put {} must fail, got {r:?}", String::from_utf8_lossy(k));
    } else {
        assert!(ok(&r), "{step}: put {}: {r:?}", String::from_utf8_lossy(k));
        m.write(k, Some(v.to_vec()));
    }
}

fn delete(c: &mut Client, m: &mut Model, k: &[u8], step: &str) {
    let r = c.cmd("delete", &[k]);
    if m.tx_full(k) {
        // The engine refuses the write; either answer is fine as long as nothing changes.
        assert!(err(&r, "TOOLARGE") || r == Resp::NotFound, "{step}: {r:?}");
        return;
    }
    if m.visible().contains_key(k) {
        assert!(ok(&r), "{step}: delete of a visible key: {r:?}");
        m.write(k, None);
    } else {
        assert_eq!(r, Resp::NotFound, "{step}: delete of a missing key");
        if m.tx.is_some() {
            m.write(k, None); // a no-op for the data; counts as a write of the tx
        }
    }
}

fn scan_matches(c: &mut Client, m: &Model, s: &Option<Vec<u8>>, e: &Option<Vec<u8>>, step: &str) {
    let args: Vec<&[u8]> = match (s, e) {
        (None, None) => vec![],
        (Some(s), None) => vec![s],
        (s, Some(e)) => vec![s.as_deref().unwrap_or(b""), e],
    };
    let want: Vec<_> = m
        .visible()
        .into_iter()
        .filter(|(k, _)| s.as_deref().is_none_or(|s| k.as_slice() >= s) && e.as_deref().is_none_or(|e| k.as_slice() < e))
        .collect();
    match c.cmd("scan", &args) {
        Resp::Ok { msg, rows } => {
            assert_eq!(rows, want, "{step}: rows");
            assert_eq!(msg, want.len().to_string(), "{step}: count message");
        }
        r => panic!("{step}: scan: {r:?}"),
    }
}

fn fill_key(prefix: u8, i: usize) -> Vec<u8> {
    let mut k = vec![prefix, b'#'];
    k.extend(format!("{i:03}").bytes());
    k
}

#[ephyra::test(gen = ops(), tests = 120)]
fn transactions_behave_like_a_map_with_an_overlay(ops: Vec<Op>) {
    let dir = TempDir::new();
    let mut server = Server::start(&dir.0);
    let mut c = server.connect();
    let mut m = Model::default();

    for (i, op) in ops.iter().enumerate() {
        let step = format!("step {i}: {op:?}");
        match op {
            Op::Put(k, v) => put(&mut c, &mut m, k, v, &step),
            Op::Get(k) => {
                let want = m.visible().get(k).map_or(Resp::NotFound, |v| Resp::Value(v.clone()));
                assert_eq!(c.cmd("get", &[k]), want, "{step}");
            }
            Op::Delete(k) => delete(&mut c, &mut m, k, &step),
            Op::Scan(s, e) => scan_matches(&mut c, &m, s, e, &step),
            Op::Begin => {
                let r = c.cmd("begin", &[]);
                if m.tx.is_some() {
                    assert!(err(&r, "TXOPEN"), "{step}: {r:?}");
                } else {
                    assert!(ok(&r), "{step}: {r:?}");
                    m.tx = Some(BTreeMap::new());
                }
            }
            Op::Commit => {
                let r = c.cmd("commit", &[]);
                match m.tx.take() {
                    None => assert!(err(&r, "NOTX"), "{step}: {r:?}"),
                    Some(tx) => {
                        assert!(ok(&r), "{step}: {r:?}");
                        for (k, v) in tx {
                            match v {
                                Some(v) => m.committed.insert(k, v),
                                None => m.committed.remove(&k),
                            };
                        }
                    }
                }
            }
            Op::Rollback => {
                let r = c.cmd("rollback", &[]);
                if m.tx.take().is_none() {
                    assert!(err(&r, "NOTX"), "{step}: {r:?}");
                } else {
                    assert!(ok(&r), "{step}: {r:?}");
                }
            }
            Op::Reconnect => {
                drop(c);
                c = server.connect();
                m.tx = None; // README: an open transaction is rolled back
                // The old connection's rollback runs on the server after the
                // disconnect; a scan through the new connection must not see
                // its writes either way.
            }
            Op::Fill(p, n, size) => {
                let v = vec![b'f'; *size];
                for j in 0..*n {
                    put(&mut c, &mut m, &fill_key(*p, j), &v, &format!("{step}, key {j}"));
                }
            }
            Op::Clear(p) => {
                let doomed: Vec<_> = m.visible().keys().filter(|k| k.first() == Some(p)).cloned().collect();
                for k in doomed {
                    delete(&mut c, &mut m, &k, &step);
                }
            }
            Op::Checkpoint => assert!(ok(&c.cmd("checkpoint", &[])), "{step}"),
            Op::Verify => {
                let r = c.cmd("verify", &[]);
                assert!(ok(&r), "{step}: {r:?}");
            }
            Op::Crash => {
                drop(c);
                server.kill();
                server = Server::start(&dir.0);
                c = server.connect();
                m.tx = None; // never committed: gone
            }
        }
    }

    // Leave an open transaction unfinished, then crash: only committed data survives.
    drop(c);
    server.kill();
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    m.tx = None;
    scan_matches(&mut c, &m, &None, &None, "after the final crash");
    let r = c.cmd("verify", &[]);
    assert!(ok(&r), "verify after the final crash: {r:?}");
}
