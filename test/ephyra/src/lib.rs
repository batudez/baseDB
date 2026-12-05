//! Drives a real baseDB server for the property tests (NOTES.md): builds
//! `cmd/basedb` once, starts `basedb -serve` processes on fresh directories,
//! kills them hard (no clean shutdown, like a crash), and speaks the text
//! protocol of `internal/protocol`.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The repository root (this crate is test/ephyra).
fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join("..")
}

/// Builds cmd/basedb once per test process and returns the binary.
pub fn basedb_exe() -> &'static Path {
    static EXE: OnceLock<PathBuf> = OnceLock::new();
    EXE.get_or_init(|| {
        let out = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("basedb-under-test-{}.exe", std::process::id()));
        let status = Command::new("go")
            .args(["build", "-o"])
            .arg(&out)
            .arg("./cmd/basedb")
            .current_dir(repo())
            .env("GOTOOLCHAIN", "local")
            .env("CGO_ENABLED", "0")
            .status()
            .expect("run go build (is Go on PATH?)");
        assert!(status.success(), "go build ./cmd/basedb failed");
        out
    })
}

/// A fresh, empty directory for one database. Removed on drop.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> TempDir {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "basedb-ephyra-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A running `basedb -serve` process.
pub struct Server {
    child: Child,
    pub addr: String,
}

impl Server {
    /// Starts a server on dir and waits until it listens.
    pub fn start(dir: &Path) -> Server {
        Server::start_with(dir, &[])
    }

    /// Like start, with extra flags (e.g. -max-conns 2).
    pub fn start_with(dir: &Path, flags: &[&str]) -> Server {
        let mut child = Command::new(basedb_exe())
            .arg("-dir")
            .arg(dir)
            .args(flags)
            .args(["-serve", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start basedb");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let Some(rest) = line.split("listening on ").nth(1) else {
            let mut err = String::new();
            let _ = std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err);
            let _ = child.kill();
            panic!("basedb did not start: stdout {line:?}, stderr {err:?}");
        };
        let addr = rest.split_whitespace().next().unwrap().to_string();
        Server { child, addr }
    }

    /// Kills the process at once (TerminateProcess on Windows): no
    /// checkpoint, no clean close, as in a crash or a power cut for the
    /// process (the OS still has the written data).
    pub fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    pub fn connect(&self) -> Client {
        Client::connect(&self.addr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One response (internal/protocol: ROW lines, then one status line).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resp {
    Ok { msg: String, rows: Vec<(Vec<u8>, Vec<u8>)> },
    Value(Vec<u8>),
    NotFound,
    Err { code: String, msg: String },
}

pub struct Client {
    r: BufReader<TcpStream>,
    w: TcpStream,
}

impl Client {
    pub fn connect(addr: &str) -> Client {
        let s = TcpStream::connect(addr).expect("connect");
        // A command that takes this long has hung: fail instead of waiting forever.
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        Client { r: BufReader::new(s.try_clone().unwrap()), w: s }
    }

    /// Sends one command: the name, then every argument quoted. Panics if
    /// the connection fails.
    pub fn cmd(&mut self, name: &str, args: &[&[u8]]) -> Resp {
        self.try_cmd(name, args).unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    /// Like cmd, but a broken connection (the server was killed) is an Err.
    /// A malformed response still panics: that is a bug, not a crash.
    pub fn try_cmd(&mut self, name: &str, args: &[&[u8]]) -> Result<Resp, String> {
        let mut line = name.as_bytes().to_vec();
        for a in args {
            line.push(b' ');
            line.extend(quote(a));
        }
        self.raw(&line)
    }

    /// Sends one line exactly as given (a newline is added) and reads the
    /// response. The line must not be blank: the server answers nothing to
    /// a blank line.
    pub fn raw(&mut self, line: &[u8]) -> Result<Resp, String> {
        let mut line = line.to_vec();
        line.push(b'\n');
        self.w.write_all(&line).map_err(|e| format!("send: {e}"))?;
        let mut rows = Vec::new();
        loop {
            let mut l = Vec::new();
            let n = self.r.read_until(b'\n', &mut l).map_err(|e| format!("no answer: {e}"))?;
            if n == 0 {
                return Err("server closed the connection".into());
            }
            assert_eq!(l.pop(), Some(b'\n'), "response line without newline");
            if let Some(rest) = l.strip_prefix(b"ROW ") {
                let (k, rest) = unquote(rest);
                let (v, rest) = unquote(rest.strip_prefix(b" ").expect("ROW: space before value"));
                assert!(rest.is_empty(), "ROW: junk after value: {:?}", rest);
                rows.push((k, v));
                continue;
            }
            if l == b"OK" || l.starts_with(b"OK ") {
                let msg = String::from_utf8_lossy(l.get(3..).unwrap_or(&[])).into_owned();
                return Ok(Resp::Ok { msg, rows });
            }
            assert!(rows.is_empty(), "ROW lines before a non-OK status");
            if let Some(rest) = l.strip_prefix(b"VALUE ") {
                let (v, rest) = unquote(rest);
                assert!(rest.is_empty(), "VALUE: junk after value");
                return Ok(Resp::Value(v));
            }
            if l == b"NOT_FOUND" {
                return Ok(Resp::NotFound);
            }
            if let Some(rest) = l.strip_prefix(b"ERR ") {
                let s = String::from_utf8_lossy(rest).into_owned();
                let (code, msg) = s.split_once(' ').unwrap_or((&s, ""));
                return Ok(Resp::Err { code: code.to_string(), msg: msg.to_string() });
            }
            panic!("unknown response line {:?}", String::from_utf8_lossy(&l));
        }
    }
}

/// Quotes any bytes for a request: letters and digits as they are,
/// everything else as \xHH (internal/protocol Tokenize accepts both).
pub fn quote(b: &[u8]) -> Vec<u8> {
    let mut out = vec![b'"'];
    for &c in b {
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else {
            out.extend(format!("\\x{c:02x}").bytes());
        }
    }
    out.push(b'"');
    out
}

/// Reads one quoted string (internal/protocol Quote) from the start of s;
/// returns it and the rest of s.
pub fn unquote(s: &[u8]) -> (Vec<u8>, &[u8]) {
    assert_eq!(s.first(), Some(&b'"'), "expected a quoted string: {:?}", String::from_utf8_lossy(s));
    let mut out = Vec::new();
    let mut i = 1;
    while i < s.len() {
        match s[i] {
            b'"' => return (out, &s[i + 1..]),
            b'\\' => {
                i += 1;
                match s[i] {
                    b'"' => out.push(b'"'),
                    b'\\' => out.push(b'\\'),
                    b'n' => out.push(b'\n'),
                    b't' => out.push(b'\t'),
                    b'r' => out.push(b'\r'),
                    b'0' => out.push(0),
                    b'x' => {
                        let h = std::str::from_utf8(&s[i + 1..i + 3]).unwrap();
                        out.push(u8::from_str_radix(h, 16).unwrap());
                        i += 2;
                    }
                    e => panic!("unknown escape \\{} in a response", e as char),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    panic!("unterminated quoted string in a response");
}
