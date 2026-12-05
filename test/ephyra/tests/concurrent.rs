//! P7 (NOTES.md): readers without a transaction while writers change the
//! tree's shape (week 10 released the tree latch before the fsync).
//!
//! - Every value a reader gets is one that was written for that key: values
//!   are "<key>=<seq>|" padded, so a torn value, a value under the wrong key
//!   or garbage is visible. Scans return strictly increasing keys.
//! - Each key has one writer, so after the run (and after a hard kill and
//!   restart) its value is the last acknowledged write, or the one in flight.
//! - When every client is gone, no lock is held (stats "N held now").
//! - Clients also run checkpoints, so the kill can land in one.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use basedb_ephyra::{Client, Resp, Server, TempDir};
use ephyra::{Arbitrary, gens};

#[derive(Clone, Debug, Arbitrary)]
pub enum WAct {
    Checkpoint,
    Put(#[ephyra(gen = gens::int(0u8..=30))] u8, #[ephyra(gen = gens::pick_from(vec![5usize, 200, 900]))] usize),
    Delete(#[ephyra(gen = gens::int(0u8..=30))] u8),
    /// One transaction writing keys first..first+n of this writer.
    Batch(#[ephyra(gen = gens::int(0u8..=30))] u8, #[ephyra(gen = gens::int(1u8..=40))] u8, #[ephyra(gen = gens::pick_from(vec![5usize, 900]))] usize),
}

#[derive(Clone, Debug, Arbitrary)]
pub struct Plan {
    #[ephyra(gen = gens::vec(gens::vec(ephyra::any::<WAct>()).len(0..=25)).len(1..=4))]
    writers: Vec<Vec<WAct>>,
    #[ephyra(gen = gens::int(1usize..=3))]
    readers: usize,
    #[ephyra(gen = gens::option(gens::int(0u64..=500)))]
    crash_ms: Option<u64>,
}

fn key(w: usize, i: u8) -> Vec<u8> {
    format!("w{w}:{i:03}").into_bytes()
}

fn value(k: &[u8], seq: u64, len: usize) -> Vec<u8> {
    let mut v = k.to_vec();
    v.extend(format!("={seq}|").bytes());
    while v.len() < len {
        v.push(b'.');
    }
    v
}

/// The seq of a well-formed value of key k, or None.
fn parse(k: &[u8], v: &[u8]) -> Option<u64> {
    let rest = v.strip_prefix(k)?.strip_prefix(b"=")?;
    let bar = rest.iter().position(|&b| b == b'|')?;
    if !rest[bar + 1..].iter().all(|&b| b == b'.') {
        return None;
    }
    std::str::from_utf8(&rest[..bar]).ok()?.parse().ok()
}

/// What each key's writer did: last acknowledged state and the one in flight
/// (Some(seq) = value with seq, None = deleted).
#[derive(Clone, Copy, Debug, Default)]
struct KeyLog {
    acked: Option<u64>,
    attempted: Option<u64>,
}

struct Gone;

fn writer(addr: &str, w: usize, acts: &[WAct], log: &Mutex<BTreeMap<Vec<u8>, KeyLog>>, problems: &Mutex<Vec<String>>) -> Result<(), Gone> {
    let mut c = Client::connect(addr);
    let mut seq = 0u64;
    let bad = |what: String| problems.lock().unwrap().push(what);
    for act in acts {
        match *act {
            WAct::Checkpoint => {
                let r = c.try_cmd("checkpoint", &[]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. }) {
                    bad(format!("checkpoint: {r:?}"));
                }
            }
            WAct::Put(i, len) => {
                seq += 1;
                let k = key(w, i);
                log.lock().unwrap().entry(k.clone()).or_default().attempted = Some(seq);
                let r = c.try_cmd("put", &[&k, &value(&k, seq, len)]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. }) {
                    bad(format!("put: {r:?}"));
                    return Err(Gone);
                }
                log.lock().unwrap().get_mut(&k).unwrap().acked = Some(seq);
            }
            WAct::Delete(i) => {
                let k = key(w, i);
                {
                    let mut l = log.lock().unwrap();
                    let e = l.entry(k.clone()).or_default();
                    e.attempted = None;
                }
                let r = c.try_cmd("delete", &[&k]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. } | Resp::NotFound) {
                    bad(format!("delete: {r:?}"));
                    return Err(Gone);
                }
                log.lock().unwrap().get_mut(&k).unwrap().acked = None;
            }
            WAct::Batch(first, n, len) => {
                // Keys are this writer's own, so no other transaction competes for them.
                let keys: Vec<_> = (0..n).map(|j| key(w, first.wrapping_add(j) % 31)).collect();
                let r = c.try_cmd("begin", &[]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. }) {
                    bad(format!("begin: {r:?}"));
                    return Err(Gone);
                }
                seq += 1;
                for k in &keys {
                    let r = c.try_cmd("put", &[k, &value(k, seq, len)]).map_err(|_| Gone)?;
                    if !matches!(r, Resp::Ok { .. }) {
                        bad(format!("batch put: {r:?}"));
                        return Err(Gone);
                    }
                }
                {
                    let mut l = log.lock().unwrap();
                    for k in &keys {
                        l.entry(k.clone()).or_default().attempted = Some(seq);
                    }
                }
                let r = c.try_cmd("commit", &[]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. }) {
                    bad(format!("commit: {r:?}"));
                    return Err(Gone);
                }
                let mut l = log.lock().unwrap();
                for k in &keys {
                    l.get_mut(k).unwrap().acked = Some(seq);
                }
            }
        }
    }
    Ok(())
}

/// Scans and gets until stop; every row must be well-formed and sorted.
fn reader(addr: &str, stop: &std::sync::atomic::AtomicBool, problems: &Mutex<Vec<String>>) {
    let mut c = Client::connect(addr);
    let mut n = 0u32;
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        n += 1;
        let Ok(r) = c.try_cmd("scan", &[]) else { return };
        let Resp::Ok { rows, msg } = r else {
            problems.lock().unwrap().push(format!("reader scan: {r:?}"));
            return;
        };
        if msg != rows.len().to_string() {
            problems.lock().unwrap().push(format!("reader scan: count message {msg} for {} rows", rows.len()));
        }
        for w in rows.windows(2) {
            if w[0].0 >= w[1].0 {
                problems.lock().unwrap().push(format!("reader scan: keys out of order: {:?} then {:?}",
                    String::from_utf8_lossy(&w[0].0), String::from_utf8_lossy(&w[1].0)));
                return;
            }
        }
        for (k, v) in &rows {
            if parse(k, v).is_none() {
                problems.lock().unwrap().push(format!("reader scan: key {:?} has a value that was never written for it: {:?}",
                    String::from_utf8_lossy(k), String::from_utf8_lossy(&v[..v.len().min(60)])));
                return;
            }
        }
        // A point read of one of the keys just seen.
        if let Some((k, _)) = rows.get(n as usize % rows.len().max(1)) {
            let Ok(r) = c.try_cmd("get", &[k]) else { return };
            match &r {
                Resp::Value(v) if parse(k, v).is_some() => {}
                Resp::NotFound => {} // deleted in between: fine
                _ => {
                    problems.lock().unwrap().push(format!("reader get {:?}: {r:?}", String::from_utf8_lossy(k)));
                    return;
                }
            }
        }
    }
}

fn held_locks(c: &mut Client) -> u64 {
    let Resp::Ok { rows, .. } = c.cmd("stats", &[]) else { panic!("stats") };
    let (_, v) = rows.iter().find(|(k, _)| k == b"locks").expect("stats has a locks row");
    let s = String::from_utf8_lossy(v);
    s.split(", ").find(|p| p.ends_with("held now")).and_then(|p| p.split(' ').next()?.parse().ok()).expect("held now")
}

#[ephyra::test(gen = ephyra::any::<Plan>(), tests = 60)]
fn readers_see_only_written_values_and_writes_survive(plan: Plan) {
    let dir = TempDir::new();
    let server = Server::start(&dir.0);
    let addr = server.addr.clone();
    let log = Mutex::new(BTreeMap::<Vec<u8>, KeyLog>::new());
    let problems = Mutex::new(Vec::<String>::new());
    let stop = std::sync::atomic::AtomicBool::new(false);
    let mut server = Some(server);

    std::thread::scope(|s| {
        let readers: Vec<_> = (0..plan.readers).map(|_| s.spawn(|| reader(&addr, &stop, &problems))).collect();
        let writers: Vec<_> = plan
            .writers
            .iter()
            .enumerate()
            .map(|(w, acts)| {
                let (addr, log, problems) = (&addr, &log, &problems);
                s.spawn(move || {
                    let _ = writer(addr, w, acts, log, problems);
                })
            })
            .collect();
        if let Some(ms) = plan.crash_ms {
            std::thread::sleep(Duration::from_millis(ms));
            server.take().unwrap().kill();
        }
        for h in writers {
            h.join().unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for h in readers {
            h.join().unwrap();
        }
    });
    let p = problems.lock().unwrap().clone();
    assert!(p.is_empty(), "during the run: {p:#?}");

    // Every client is gone: no lock may still be held (if the server lived).
    if let Some(s) = &server {
        let mut c = s.connect();
        // Sessions close when the server sees the disconnect; give it a moment.
        let mut held = held_locks(&mut c);
        for _ in 0..50 {
            if held == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
            held = held_locks(&mut c);
        }
        assert_eq!(held, 0, "locks still held after every client left");
    }

    if let Some(s) = server.take() {
        s.kill();
    }
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    let Resp::Ok { rows, .. } = c.cmd("scan", &[]) else { panic!("scan after restart") };
    let stored: BTreeMap<_, _> = rows.into_iter().collect();
    for (k, l) in log.lock().unwrap().iter() {
        let got = stored.get(k).map(|v| parse(k, v).unwrap_or_else(|| panic!("after restart, {:?} has a malformed value", String::from_utf8_lossy(k))));
        assert!(
            got == l.acked || got == l.attempted,
            "after restart, {:?} is {got:?}; last acknowledged {:?}, in flight {:?}",
            String::from_utf8_lossy(k), l.acked, l.attempted
        );
    }
    for k in stored.keys() {
        assert!(log.lock().unwrap().contains_key(k), "after restart, a key nobody wrote: {:?}", String::from_utf8_lossy(k));
    }
    let r = c.cmd("verify", &[]);
    assert!(matches!(r, Resp::Ok { .. }), "verify after restart: {r:?}");
}
