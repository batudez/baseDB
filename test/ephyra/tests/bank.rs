//! P5 (NOTES.md): concurrent clients move money between accounts in
//! transactions and retry when they are chosen as deadlock victims;
//! auditors sum all accounts inside a transaction, which must always give
//! the starting total (README: transactions are serializable). Every client
//! also bumps its own counter with autocommit puts: an acknowledged value
//! must survive. The server may be killed hard in the middle of it all.

use std::sync::Mutex;
use std::time::Duration;

use basedb_ephyra::{Client, Resp, Server, TempDir};
use ephyra::{Arbitrary, gens};

const START: u64 = 100;

#[derive(Clone, Debug, Arbitrary)]
pub enum Act {
    Audit,
    Bump,
    Transfer(
        #[ephyra(gen = gens::int(0usize..=5))] usize,
        #[ephyra(gen = gens::int(0usize..=5))] usize,
        #[ephyra(gen = gens::int(1u64..=50))] u64,
    ),
}

#[derive(Clone, Debug, Arbitrary)]
pub struct Plan {
    #[ephyra(gen = gens::int(2usize..=6))]
    accounts: usize,
    #[ephyra(gen = gens::vec(gens::vec(ephyra::any::<Act>()).len(0..=12)).len(1..=6))]
    clients: Vec<Vec<Act>>,
    /// Kill the server this many ms after the clients start (None: after they finish).
    #[ephyra(gen = gens::option(gens::int(0u64..=300)))]
    crash_ms: Option<u64>,
}

fn acct(i: usize) -> Vec<u8> {
    format!("acct:{i}").into_bytes()
}

fn num(r: &Resp) -> Option<u64> {
    match r {
        Resp::Value(v) => std::str::from_utf8(v).ok()?.parse().ok(),
        _ => None,
    }
}

fn code(r: &Resp) -> Option<&str> {
    match r {
        Resp::Err { code, .. } => Some(code),
        _ => None,
    }
}

/// Why a client stopped early: the connection broke (the crash).
struct Gone;

/// Runs f until it does not end in a deadlock. f returns Ok(true) when the
/// transaction committed or was given up on purpose, Ok(false) to retry.
fn retry(mut f: impl FnMut() -> Result<bool, Gone>) -> Result<(), Gone> {
    for _ in 0..100 {
        if f()? {
            return Ok(());
        }
    }
    Ok(()) // gave up: livelock is not what this test checks
}

/// One command inside a transaction: Ok(None) if this transaction was
/// rolled back as a deadlock victim.
fn tx_cmd(c: &mut Client, name: &str, args: &[&[u8]], problems: &Mutex<Vec<String>>) -> Result<Option<Resp>, Gone> {
    let r = c.try_cmd(name, args).map_err(|_| Gone)?;
    match code(&r) {
        Some("DEADLOCK") => Ok(None),
        Some("CLOSED") => Err(Gone),
        Some(_) => {
            problems.lock().unwrap().push(format!("{name}: unexpected {r:?}"));
            Err(Gone)
        }
        None => Ok(Some(r)),
    }
}

fn audit(c: &mut Client, accounts: usize, problems: &Mutex<Vec<String>>, when: &str) -> Result<(), Gone> {
    retry(|| {
        if tx_cmd(c, "begin", &[], problems)?.is_none() {
            return Ok(false);
        }
        let Some(r) = tx_cmd(c, "prefix", &[b"acct:"], problems)? else { return Ok(false) };
        let Resp::Ok { rows, .. } = r else { unreachable!() };
        let sum: u64 = rows.iter().map(|(_, v)| std::str::from_utf8(v).unwrap().parse::<u64>().unwrap()).sum();
        if rows.len() != accounts || sum != START * accounts as u64 {
            problems.lock().unwrap().push(format!(
                "{when}: audit inside a transaction saw {} accounts summing to {sum}, want {accounts} summing to {}: {rows:?}",
                rows.len(),
                START * accounts as u64
            ));
        }
        Ok(tx_cmd(c, "commit", &[], problems)?.is_some())
    })
}

fn client(addr: &str, me: usize, acts: &[Act], accounts: usize, bumps: &Mutex<Vec<(u64, u64)>>, problems: &Mutex<Vec<String>>) -> Result<(), Gone> {
    let mut c = Client::connect(addr);
    let ctr = format!("ctr:{me}").into_bytes();
    let mut n = 0u64;
    for act in acts {
        match *act {
            Act::Audit => audit(&mut c, accounts, problems, "during the run")?,
            Act::Bump => {
                n += 1;
                bumps.lock().unwrap()[me].1 = n; // attempted
                let r = c.try_cmd("put", &[&ctr, n.to_string().as_bytes()]).map_err(|_| Gone)?;
                if !matches!(r, Resp::Ok { .. }) {
                    problems.lock().unwrap().push(format!("bump: {r:?}"));
                    return Err(Gone);
                }
                bumps.lock().unwrap()[me].0 = n; // acknowledged
            }
            Act::Transfer(from, to, amount) => {
                let (from, to) = (from % accounts, to % accounts);
                if from == to {
                    continue;
                }
                retry(|| {
                    if tx_cmd(&mut c, "begin", &[], problems)?.is_none() {
                        return Ok(false);
                    }
                    let Some(a) = tx_cmd(&mut c, "get", &[&acct(from)], problems)? else { return Ok(false) };
                    let Some(b) = tx_cmd(&mut c, "get", &[&acct(to)], problems)? else { return Ok(false) };
                    let (Some(a), Some(b)) = (num(&a), num(&b)) else {
                        problems.lock().unwrap().push(format!("transfer read {a:?}, {b:?}"));
                        return Err(Gone);
                    };
                    if a < amount {
                        tx_cmd(&mut c, "rollback", &[], problems)?;
                        return Ok(true);
                    }
                    let (na, nb) = ((a - amount).to_string(), (b + amount).to_string());
                    if tx_cmd(&mut c, "put", &[&acct(from), na.as_bytes()], problems)?.is_none() {
                        return Ok(false);
                    }
                    if tx_cmd(&mut c, "put", &[&acct(to), nb.as_bytes()], problems)?.is_none() {
                        return Ok(false);
                    }
                    Ok(tx_cmd(&mut c, "commit", &[], problems)?.is_some())
                })?;
            }
        }
    }
    Ok(())
}

#[ephyra::test(gen = ephyra::any::<Plan>(), tests = 60)]
fn transfers_keep_the_total_and_acknowledged_writes_survive(plan: Plan) {
    let dir = TempDir::new();
    let server = Server::start(&dir.0);
    {
        let mut c = server.connect();
        assert!(matches!(c.cmd("begin", &[]), Resp::Ok { .. }));
        for i in 0..plan.accounts {
            assert!(matches!(c.cmd("put", &[&acct(i), START.to_string().as_bytes()]), Resp::Ok { .. }));
        }
        assert!(matches!(c.cmd("commit", &[]), Resp::Ok { .. }));
    }

    let bumps = Mutex::new(vec![(0u64, 0u64); plan.clients.len()]);
    let problems = Mutex::new(Vec::<String>::new());
    let addr = server.addr.clone();
    let mut server = Some(server);
    std::thread::scope(|s| {
        let handles: Vec<_> = plan
            .clients
            .iter()
            .enumerate()
            .map(|(me, acts)| {
                let (addr, bumps, problems) = (&addr, &bumps, &problems);
                s.spawn(move || {
                    let _ = client(addr, me, acts, plan.accounts, bumps, problems);
                })
            })
            .collect();
        if let Some(ms) = plan.crash_ms {
            std::thread::sleep(Duration::from_millis(ms));
            server.take().unwrap().kill();
        }
        for h in handles {
            h.join().expect("a client thread panicked");
        }
    });
    let problems_so_far = problems.lock().unwrap().clone();
    assert!(problems_so_far.is_empty(), "during the run: {problems_so_far:#?}");

    // Crash (if not done yet), restart, check.
    if let Some(s) = server.take() {
        s.kill();
    }
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    let _ = audit(&mut c, plan.accounts, &problems, "after the crash");
    let after = problems.lock().unwrap().clone();
    assert!(after.is_empty(), "after the crash: {after:#?}");

    for (me, &(acked, attempted)) in bumps.lock().unwrap().iter().enumerate() {
        let r = c.cmd("get", &[format!("ctr:{me}").as_bytes()]);
        let got = num(&r).unwrap_or(0);
        assert!(
            got == acked || got == attempted,
            "client {me}: counter is {got} after the crash; acknowledged {acked}, last attempted {attempted}"
        );
    }
    let r = c.cmd("verify", &[]);
    assert!(matches!(r, Resp::Ok { .. }), "verify after the crash: {r:?}");
}
