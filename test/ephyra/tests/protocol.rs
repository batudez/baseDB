//! P6: the text protocol (internal/protocol). Two properties:
//!
//! - Unquoted arguments round-trip. protocol.Tokenize: "Outside quotes,
//!   arguments are separated by spaces and tabs and taken literally." So
//!   `put K V` with K and V free of spaces, tabs, quotes and newlines must
//!   store exactly K and V. (A final \r is excluded: ReadLine strips it on
//!   purpose, so that telnet's \r\n line ends work, README "As a server".)
//! - Any non-blank line gets exactly one well-formed response, and the
//!   connection keeps working after it (except a line over MaxLine, which
//!   is answered and then closes the connection, by design).

use basedb_ephyra::{Resp, Server, TempDir};
use ephyra::prelude::*;
use ephyra::gens;

/// Bytes allowed in an unquoted argument: anything but the separators,
/// the quote, a newline, and \r (stripped at the end of a line on purpose).
fn literal_byte(g: &mut Source) -> u8 {
    loop {
        let b = match *g.weighted(&[(4, 0u8), (2, 1), (1, 2)]) {
            0 => *g.pick(b"abcxyz019:._-"),
            1 => *g.pick(&[0x0b, 0x0c, 0x1c, 0x1d, 0x1e, 0x1f, 0x00, 0x7f, b'\\', 0xc2, 0x85, 0xa0, 0xe3, 0x80, 0x80]),
            _ => g.int(0u8..=255),
        };
        if !matches!(b, b' ' | b'\t' | b'"' | b'\n' | b'\r') {
            return b;
        }
    }
}

/// Some arguments are whole multi-byte characters that Unicode calls
/// whitespace (NBSP, NEL, ideographic space), placed at the ends.
fn literal_arg(g: &mut Source) -> Vec<u8> {
    let mut a: Vec<u8> = (0..g.int(1usize..=6)).map(|_| literal_byte(g)).collect();
    if g.bool_with(0.3) {
        let ws: &[&[u8]] = &[b"\x0b", b"\x0c", "\u{a0}".as_bytes(), "\u{85}".as_bytes(), "\u{3000}".as_bytes()];
        let w = *g.pick(ws);
        if g.bool() { a.extend_from_slice(w) } else { a.splice(0..0, w.iter().copied()); }
    }
    // A first byte that starts a quote or a separator is not literal.
    if a.is_empty() || a[0] == b'"' {
        a.insert(0, b'a');
    }
    a
}

#[ephyra::shrinker]
fn shrink_arg(a: &Vec<u8>) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for i in 0..a.len() {
        if a.len() > 1 {
            let mut c = a.clone();
            c.remove(i);
            out.push(c);
        }
    }
    out
}

#[ephyra::generator]
pub fn literal_args() -> impl Gen<Value = Vec<u8>> {
    literal_arg.with_shrink(shrink_arg)
}

#[ephyra::test(gen = (literal_args(), literal_args()), tests = 400)]
fn unquoted_arguments_are_taken_literally(kv: (Vec<u8>, Vec<u8>)) {
    let (k, v) = kv;
    let dir = TempDir::new();
    let server = Server::start(&dir.0);
    let mut c = server.connect();

    let mut line = b"put ".to_vec();
    line.extend(&k);
    line.push(b' ');
    line.extend(&v);
    let r = c.raw(&line).unwrap();
    assert!(matches!(r, Resp::Ok { .. }), "put {k:?} {v:?} (unquoted): {r:?}");

    // Read back with quoted arguments, which leave no room for interpretation.
    let (_, rows) = match c.cmd("scan", &[]) {
        Resp::Ok { msg, rows } => (msg, rows),
        r => panic!("scan: {r:?}"),
    };
    assert_eq!(rows, vec![(k.clone(), v.clone())], "stored pair differs from the unquoted arguments sent");
}

/// A request line from pieces of the grammar and of junk.
fn junk_line(g: &mut Source) -> Vec<u8> {
    let mut line = Vec::new();
    for _ in 0..g.int(1usize..=5) {
        if !line.is_empty() {
            line.push(*g.pick(b" \t"));
        }
        match *g.weighted(&[(3, 0u8), (3, 1), (2, 2), (1, 3)]) {
            0 => line.extend_from_slice(g.pick(&[
                &b"put"[..], b"GET", b"get", b"delete", b"del", b"scan", b"prefix", b"count", b"begin",
                b"commit", b"rollback", b"stats", b"verify", b"checkpoint", b"ping", b"help", b"PiNg",
            ])),
            1 => line.extend_from_slice(g.pick(&[
                &b"\"\""[..], b"\"unterminated", b"\"bad \\q escape\"", b"\"\\x4\"", b"\"\\xZZ\"", b"\"\\x41\"",
                b"\"a\\\"b\"", b"\"\\\\\"", b"\"tab\\there\"", b"\"\\0\"", b"x\"y\"z", b"\"",
            ])),
            2 => line.extend((0..g.int(1usize..=8)).map(|_| *g.pick(b"abc:019"))),
            _ => line.extend((0..g.int(1usize..=8)).map(|_| g.int(1u8..=255)).filter(|&b| b != b'\n')),
        }
    }
    if line.iter().all(|b| b.is_ascii_whitespace()) {
        line.push(b'x');
    }
    line
}

#[ephyra::generator]
pub fn junk_lines() -> impl Gen<Value = Vec<Vec<u8>>> {
    gens::vec(junk_line).len(1..=20)
}

#[ephyra::test(gen = junk_lines(), tests = 300)]
fn every_line_gets_one_answer_and_the_connection_survives(lines: Vec<Vec<u8>>) {
    let dir = TempDir::new();
    let server = Server::start(&dir.0);
    let mut c = server.connect();
    for (i, line) in lines.iter().enumerate() {
        let r = c.raw(line).unwrap_or_else(|e| panic!("line {i} {:?}: {e}", String::from_utf8_lossy(line)));
        if let Resp::Err { code, .. } = &r {
            assert!(code != "INTERNAL", "line {i} {:?}: internal error {r:?}", String::from_utf8_lossy(line));
        }
        if matches!(&r, Resp::Ok { msg, .. } if msg == "bye") {
            return; // quit/exit closes the connection by design
        }
    }
    assert_eq!(c.raw(b"ping").unwrap(), Resp::Ok { msg: "PONG".into(), rows: vec![] }, "ping after the lines");
}
