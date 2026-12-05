//! P8: the connection limit. README flags table: "-max-conns: server:
//! clients served at once"; server.Options: "One more gets "ERR BUSY" and
//! is disconnected." So a client over the limit that sends a command must
//! read `ERR BUSY ...`, not a broken connection, and the clients within the
//! limit keep working.

use basedb_ephyra::{Client, Resp, Server, TempDir};
use ephyra::{Arbitrary, gens};

#[derive(Clone, Debug, Arbitrary)]
pub struct Case {
    #[ephyra(gen = gens::int(1usize..=4))]
    limit: usize,
    /// How many clients beyond the limit try to connect.
    #[ephyra(gen = gens::int(1usize..=3))]
    extra: usize,
    /// Send the command before reading the answer (what a client normally
    /// does), or wait a little first so the refusal arrives before it.
    #[ephyra(gen = gens::bool())]
    wait_first: bool,
}

#[ephyra::test(gen = ephyra::any::<Case>(), tests = 200)]
fn a_client_over_the_limit_reads_err_busy(case: Case) {
    let dir = TempDir::new();
    let limit = case.limit.to_string();
    let server = Server::start_with(&dir.0, &["-max-conns", &limit]);

    let mut inside: Vec<Client> = (0..case.limit).map(|_| server.connect()).collect();
    for c in &mut inside {
        assert_eq!(c.cmd("ping", &[]), Resp::Ok { msg: "PONG".into(), rows: vec![] }, "a client within the limit");
    }
    for i in 0..case.extra {
        let mut c = server.connect();
        if case.wait_first {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        match c.try_cmd("ping", &[]) {
            Ok(Resp::Err { code, .. }) if code == "BUSY" => {}
            other => panic!("client {} over a limit of {}: want ERR BUSY, got {other:?}", i + 1, case.limit),
        }
    }
    for c in &mut inside {
        assert_eq!(c.cmd("ping", &[]), Resp::Ok { msg: "PONG".into(), rows: vec![] }, "after the refusals");
    }
}
