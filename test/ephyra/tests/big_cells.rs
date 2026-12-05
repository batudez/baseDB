//! P1/P2/P4 with only big cells: keys of 200–256 bytes and values of up to
//! 1,024 (README "Limits"). Internal pages hold separator keys, so big keys
//! make internal splits, deep trees, and root growth and shrink frequent;
//! deletes free leaves and pull the tree back down.

use std::collections::BTreeMap;

use basedb_ephyra::{Resp, Server, TempDir};
use ephyra::{Arbitrary, gens};

/// Key number n (0..80) as a 200–256 byte key: the number first, so keys
/// sort by number and share no long prefix with each other.
fn big_key(n: u8, len: usize) -> Vec<u8> {
    let mut k = format!("{n:03}").into_bytes();
    k.resize(len, b'p');
    k
}

#[derive(Clone, Debug, Arbitrary)]
pub enum Op {
    Verify,
    Get(#[ephyra(gen = gens::int(0u8..=79))] u8),
    Put(
        #[ephyra(gen = gens::int(0u8..=79))] u8,
        #[ephyra(gen = gens::pick_from(vec![200usize, 240, 255, 256]))] usize,
        #[ephyra(gen = gens::pick_from(vec![0usize, 500, 1000, 1024]))] usize,
    ),
    Delete(#[ephyra(gen = gens::int(0u8..=79))] u8),
    /// Delete a run of key numbers lo..=lo+n (frees whole leaves).
    DeleteRun(#[ephyra(gen = gens::int(0u8..=79))] u8, #[ephyra(gen = gens::int(1u8..=40))] u8),
    /// Put a run of key numbers lo..=lo+n with the given sizes, in one transaction.
    PutRun(#[ephyra(gen = gens::int(0u8..=79))] u8, #[ephyra(gen = gens::int(1u8..=40))] u8,
           #[ephyra(gen = gens::pick_from(vec![200usize, 256]))] usize, #[ephyra(gen = gens::pick_from(vec![500usize, 1024]))] usize),
    Scan,
    Checkpoint,
    Crash,
}

/// The stored key for number n: whichever length it was last put with.
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn find(m: &Model, n: u8) -> Option<Vec<u8>> {
    let p = format!("{n:03}").into_bytes();
    m.keys().find(|k| k.starts_with(&p)).cloned()
}

#[ephyra::test(gen = gens::vec(ephyra::any::<Op>()).len(0..=60), tests = 120)]
fn big_cells_behave_like_a_sorted_map(ops: Vec<Op>) {
    let dir = TempDir::new();
    let mut server = Server::start(&dir.0);
    let mut c = server.connect();
    let mut m = Model::new();
    let okr = |r: &Resp| matches!(r, Resp::Ok { .. });

    for (i, op) in ops.iter().enumerate() {
        let step = format!("step {i}: {op:?}");
        match *op {
            Op::Put(n, klen, vlen) => {
                // A number has one key at a time: replace one of another length.
                if let Some(old) = find(&m, n).filter(|k| k.len() != klen) {
                    assert!(okr(&c.cmd("delete", &[&old])), "{step}: delete old length");
                    m.remove(&old);
                }
                let (k, v) = (big_key(n, klen), vec![b'v'; vlen]);
                let r = c.cmd("put", &[&k, &v]);
                assert!(okr(&r), "{step}: {r:?}");
                m.insert(k, v);
            }
            Op::PutRun(lo, n, klen, vlen) => {
                assert!(okr(&c.cmd("begin", &[])), "{step}");
                for j in lo..=lo.saturating_add(n).min(79) {
                    if let Some(old) = find(&m, j).filter(|k| k.len() != klen) {
                        assert!(okr(&c.cmd("delete", &[&old])), "{step}: delete old length");
                        m.remove(&old);
                    }
                    let (k, v) = (big_key(j, klen), vec![b'r'; vlen]);
                    let r = c.cmd("put", &[&k, &v]);
                    assert!(okr(&r), "{step}: put {j}: {r:?}");
                    m.insert(k, v);
                }
                let r = c.cmd("commit", &[]);
                assert!(okr(&r), "{step}: commit: {r:?}");
            }
            Op::Get(n) => {
                if let Some(k) = find(&m, n) {
                    assert_eq!(c.cmd("get", &[&k]), Resp::Value(m[&k].clone()), "{step}");
                } else {
                    assert_eq!(c.cmd("get", &[&big_key(n, 256)]), Resp::NotFound, "{step}");
                }
            }
            Op::Delete(n) => {
                if let Some(k) = find(&m, n) {
                    assert!(okr(&c.cmd("delete", &[&k])), "{step}");
                    m.remove(&k);
                } else {
                    assert_eq!(c.cmd("delete", &[&big_key(n, 256)]), Resp::NotFound, "{step}");
                }
            }
            Op::DeleteRun(lo, n) => {
                for j in lo..=lo.saturating_add(n).min(79) {
                    if let Some(k) = find(&m, j) {
                        assert!(okr(&c.cmd("delete", &[&k])), "{step}: delete {j}");
                        m.remove(&k);
                    }
                }
            }
            Op::Scan => match c.cmd("scan", &[]) {
                Resp::Ok { rows, .. } => {
                    let want: Vec<_> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    assert_eq!(rows.len(), want.len(), "{step}: number of rows");
                    assert!(rows == want, "{step}: rows differ");
                }
                r => panic!("{step}: {r:?}"),
            },
            Op::Checkpoint => assert!(okr(&c.cmd("checkpoint", &[])), "{step}"),
            Op::Verify => {
                let r = c.cmd("verify", &[]);
                assert!(okr(&r), "{step}: {r:?}");
            }
            Op::Crash => {
                drop(c);
                server.kill();
                server = Server::start(&dir.0);
                c = server.connect();
            }
        }
    }
    drop(c);
    server.kill();
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    match c.cmd("scan", &[]) {
        Resp::Ok { rows, .. } => {
            let want: Vec<_> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert!(rows == want, "after the final crash: {} rows, want {}", rows.len(), want.len());
        }
        r => panic!("scan after the final crash: {r:?}"),
    }
    let r = c.cmd("verify", &[]);
    assert!(okr(&r), "verify after the final crash: {r:?}");
    // How deep did this case get? (coverage of internal splits; see the report labels)
    if let Resp::Ok { rows, .. } = c.cmd("stats", &[]) {
        if let Some((_, v)) = rows.iter().find(|(k, _)| k == b"tree") {
            let t = String::from_utf8_lossy(v);
            let h = t.strip_prefix("height ").and_then(|r| r.split(',').next()).unwrap_or("0").to_string();
            ephyra::classify(true, format!("final height {h}"));
            if std::env::var_os("SHOW_HEIGHT").is_some() {
                eprintln!("HEIGHT {h}");
            }
        }
    }
}
