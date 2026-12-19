//! Runs the built tether as a user does, with stand-ins for the programs it
//! drives (`tailscale`, `ssh`) first on PATH. Each stand-in records its
//! arguments, one call per line, for the test to check.

#![allow(dead_code)] // each test binary uses its own part of this

use std::ffi::OsStr;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub struct Sandbox {
    pub dir: PathBuf,
}

impl Sandbox {
    /// An empty sandbox, its directory doubling as HOME so no real config is read.
    pub fn new(test: &str) -> Sandbox {
        let dir = std::env::temp_dir().join(format!("tether-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("bin")).unwrap();
        Sandbox { dir }
    }

    /// Puts a stand-in `name` on PATH that logs its arguments to
    /// `<name>.calls`, then runs `body` as sh.
    pub fn fake(&self, name: &str, body: &str) {
        let script = self.dir.join("bin").join(name);
        let calls = self.dir.join(format!("{name}.calls"));
        fs::write(
            &script,
            format!("#!/bin/sh\necho \"$*\" >> '{}'\n{body}\n", calls.display()),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }

    pub fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.dir.join(name);
        fs::write(&path, contents).unwrap();
        path
    }

    pub fn calls(&self, name: &str) -> String {
        fs::read_to_string(self.dir.join(format!("{name}.calls"))).unwrap_or_default()
    }

    pub fn tether(&self, args: &[&str]) -> Command {
        let path = format!(
            "{}:{}",
            self.dir.join("bin").display(),
            std::env::var("PATH").unwrap()
        );
        // A tether installed into the sandbox, as an upgrade test does, runs
        // in place of the one cargo built.
        let installed = self.dir.join("bin/tether");
        let exe = if installed.exists() {
            installed
        } else {
            PathBuf::from(env!("CARGO_BIN_EXE_tether"))
        };
        let mut cmd = Command::new(exe);
        // The runtime directory too: without one, tether falls back to
        // /run/user/<uid>, where the real relay's socket and the real
        // connect's state live. And no systemd service's id, which a test
        // run from one inherits, so a connect is not taken for the
        // background one, which asks the real systemd for the desktop.
        // And no cache directory but the sandbox's, where the hub keeps
        // images, nor state directory, where the mirror keeps its copies.
        cmd.args(args)
            .env("PATH", path)
            .env("HOME", &self.dir)
            .env("XDG_RUNTIME_DIR", self.dir.join("run"))
            .env_remove("INVOCATION_ID")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("XDG_STATE_HOME")
            .env_remove("TETHER_HOST")
            .env_remove("TETHER_PORT")
            // Nor the X11 display of the desktop the tests run in, whose
            // clipboard a connect would otherwise share.
            .env_remove("DISPLAY")
            .env_remove("XAUTHORITY");
        cmd
    }

    /// Installs tether at `bin/tether` in the sandbox, replacing the one
    /// there as an upgrade does: a new file moved into its place.
    ///
    /// Returns once the new file can be run. A process another test forks
    /// while the copy is open for writing holds that open until it execs,
    /// and until then running the file fails with "text file busy".
    pub fn install_tether(&self) {
        let new = self.dir.join("bin/tether.new");
        fs::copy(env!("CARGO_BIN_EXE_tether"), &new).unwrap();
        fs::rename(&new, self.dir.join("bin/tether")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.tether(&["--version"]).output() {
                Err(err) if err.kind() == ErrorKind::ExecutableFileBusy => {
                    assert!(Instant::now() < deadline, "{err}");
                    thread::sleep(Duration::from_millis(20));
                }
                result => {
                    assert!(result.unwrap().status.success());
                    return;
                }
            }
        }
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.tether(args).output().unwrap()
    }
}

#[cfg(target_os = "linux")]
impl Sandbox {
    /// Every process still running with this sandbox's runtime directory,
    /// such as a hub a relay started, which the test never held a handle to.
    /// Found through /proc, so only on Linux: a test that counts on it is
    /// Linux-only rather than passing on an empty list elsewhere.
    pub fn processes(&self) -> Vec<i32> {
        let marker = format!("XDG_RUNTIME_DIR={}", self.dir.join("run").display());
        fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .filter_map(|entry| entry.file_name().to_str()?.parse::<i32>().ok())
            .filter(|pid| {
                fs::read(format!("/proc/{pid}/environ")).is_ok_and(|environ| {
                    environ
                        .split(|&b| b == 0)
                        .any(|var| var == marker.as_bytes())
                })
            })
            .collect()
    }
}

impl Drop for Sandbox {
    /// Kills what the test left running, even when it failed part way.
    /// Elsewhere a hub still exits on its own shortly after its relays, which
    /// each test's handles kill, have gone.
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        for pid in self.processes() {
            // SAFETY: kill only sends a signal.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

pub fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A machine's `tether connect`, killed when dropped. Its relay and the hub
/// run with the sandbox's runtime directory, so the sandbox kills those.
pub struct Connect {
    pub child: Child,
    /// Its proxy's port, which the stand-in ssh does not open.
    pub port: u16,
    /// Every frame it sent and received, shown when the test fails.
    pub log: PathBuf,
}

impl Connect {
    /// How many requests of `kind`, such as `Fetch`, this machine's tether
    /// sent the server, from the frames it logged; the log holds the
    /// relay's too, which ssh passes on.
    pub fn sent(&self, kind: &str) -> usize {
        let request = format!("request: {kind} {{");
        self.log()
            .lines()
            .filter(|line| line.starts_with("tether laptop: sent ") && line.contains(&request))
            .count()
    }

    /// Whether this machine's tether sends no more than `count` requests of
    /// `kind` for a while, for a check that something is not sent, which
    /// would come from a thread of its own some time after the copy.
    pub fn sends_no_more(&self, kind: &str, count: usize) -> bool {
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if self.sent(kind) > count {
                return false;
            }
            thread::sleep(Duration::from_millis(20));
        }
        self.sent(kind) == count
    }

    pub fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Connect {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            eprintln!(
                "{}:\n{}",
                self.log.display(),
                fs::read_to_string(&self.log).unwrap_or_default()
            );
        }
    }
}

/// A sandbox whose ssh runs the relay right here, against the sandbox's
/// hub, as the real one runs it on the server.
pub fn server(test: &str) -> Sandbox {
    let sandbox = Sandbox::new(test);
    fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    sandbox.install_tether();
    sandbox.fake("systemctl", "exit 1");
    sandbox.fake(
        "ssh",
        &format!(
            "export XDG_RUNTIME_DIR='{}'\nfor remote; do :; done\neval \"$remote\"",
            sandbox.dir.join("run").display()
        ),
    );
    sandbox
}

/// Starts `tether connect` with `runtime` as its runtime directory, and the
/// desktop at `display`, or none named.
pub fn start_connect(sandbox: &Sandbox, runtime: &Path, display: Option<&Path>) -> Connect {
    start_connect_with(sandbox, runtime, display, &[])
}

/// [`start_connect`], with more of the desktop's variables, such as its X11
/// `DISPLAY`.
pub fn start_connect_with(
    sandbox: &Sandbox,
    runtime: &Path,
    display: Option<&Path>,
    desktop: &[(&str, &OsStr)],
) -> Connect {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let log = runtime.join("connect.log");
    let mut cmd = sandbox.tether(&["connect", "--foreground"]);
    cmd.env("TETHER_PORT", port.to_string())
        .env("XDG_RUNTIME_DIR", runtime)
        .env_remove("WAYLAND_DISPLAY")
        .env("TETHER_DEBUG", "1")
        .stderr(fs::File::create(&log).unwrap());
    if let Some(display) = display {
        cmd.env("WAYLAND_DISPLAY", display);
    }
    cmd.envs(desktop.iter().copied());
    Connect {
        child: cmd.spawn().unwrap(),
        port,
        log,
    }
}

pub fn servers_laptops(sandbox: &Sandbox) -> usize {
    let out = sandbox
        .tether(&["status"])
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .output()
        .unwrap();
    stdout(&out)
        .lines()
        .filter(|line| line.starts_with("connected: "))
        .count()
}

/// Not a real PNG, which nothing here decodes, but starting as one does.
pub fn png(len: usize) -> Vec<u8> {
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.extend((0..len as u32).map(|i| (i % 251) as u8));
    png
}

/// What the server's `xclip` stand-in pastes as `mime`, as Claude Code
/// there pastes on Ctrl+V, or `None` when it fails, as with nothing of that
/// type on the clipboard.
pub fn paste_on_server(sandbox: &Sandbox, mime: &str) -> Option<Vec<u8>> {
    let out = Command::new(sandbox.dir.join("bin/xclip"))
        .args(["-selection", "clipboard", "-o", "-t", mime])
        .env("HOME", &sandbox.dir)
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .env_remove("XDG_CACHE_HOME")
        .env_remove("DISPLAY")
        .output()
        .unwrap();
    out.status.success().then_some(out.stdout)
}

/// Copies `bytes` as `mime` on the server with the `wl-copy` stand-in, as a
/// program there does, or as text with none.
pub fn copy_on_server(sandbox: &Sandbox, mime: Option<&str>, bytes: &[u8]) {
    let mut cmd = Command::new(sandbox.dir.join("bin/wl-copy"));
    if let Some(mime) = mime {
        cmd.args(["--type", mime]);
    }
    let mut child = cmd
        .env("HOME", &sandbox.dir)
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .env_remove("XDG_CACHE_HOME")
        .env_remove("WAYLAND_DISPLAY")
        .env_remove("DISPLAY")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(bytes).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
}

/// What the watcher of the connect with `runtime` last recorded.
pub fn clipboard_status(runtime: &Path) -> String {
    fs::read_to_string(runtime.join("tether-clipboard")).unwrap_or_default()
}

/// Waits for the watcher of the connect with `runtime` to record a status
/// that starts with `prefix`, and returns it.
pub fn wait_for_status(runtime: &Path, prefix: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = clipboard_status(runtime);
        if status.starts_with(prefix) {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "the clipboard never said {prefix:?}: {status:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// A stand-in for a desktop without data-control, such as GNOME: it answers
/// the Wayland requests tether makes to list what a desktop offers, offering
/// a seat and nothing else, and counts the connections made to it.
pub struct Gnome {
    connections: Arc<AtomicUsize>,
}

impl Gnome {
    pub fn listen(socket: &Path) -> Gnome {
        let listener = UnixListener::bind(socket).unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&connections);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                counted.fetch_add(1, Ordering::SeqCst);
                thread::spawn(move || Gnome::answer(stream));
            }
        });
        Gnome { connections }
    }

    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Answers one client until it leaves.
    fn answer(mut stream: UnixStream) {
        const DISPLAY: u32 = 1;
        loop {
            let mut head = [0u8; 8];
            if stream.read_exact(&mut head).is_err() {
                return;
            }
            let object = u32::from_ne_bytes(head[..4].try_into().unwrap());
            let word = u32::from_ne_bytes(head[4..].try_into().unwrap());
            let (size, opcode) = ((word >> 16) as usize, word & 0xffff);
            let mut body = vec![0u8; size - 8];
            if stream.read_exact(&mut body).is_err() {
                return;
            }
            let new_id = || u32::from_ne_bytes(body[..4].try_into().unwrap());
            let reply = match (object, opcode) {
                // wl_display.get_registry: wl_registry.global for the seat.
                (DISPLAY, 1) => {
                    let mut args = 1u32.to_ne_bytes().to_vec();
                    args.extend(wire_string("wl_seat"));
                    args.extend(7u32.to_ne_bytes());
                    event(new_id(), 0, &args)
                }
                // wl_display.sync: wl_callback.done, then wl_display.delete_id.
                (DISPLAY, 0) => {
                    let mut reply = event(new_id(), 0, &0u32.to_ne_bytes());
                    reply.extend(event(DISPLAY, 1, &new_id().to_ne_bytes()));
                    reply
                }
                _ => continue,
            };
            if stream.write_all(&reply).is_err() {
                return;
            }
        }
    }
}

/// A Wayland event on `object`.
fn event(object: u32, opcode: u32, args: &[u8]) -> Vec<u8> {
    let mut message = object.to_ne_bytes().to_vec();
    message.extend((((8 + args.len() as u32) << 16) | opcode).to_ne_bytes());
    message.extend(args);
    message
}

/// A string as Wayland sends one: its length with the NUL, then it, padded
/// to 4 bytes.
fn wire_string(text: &str) -> Vec<u8> {
    let mut bytes = ((text.len() + 1) as u32).to_ne_bytes().to_vec();
    bytes.extend(text.as_bytes());
    bytes.push(0);
    while !bytes.len().is_multiple_of(4) {
        bytes.push(0);
    }
    bytes
}

/// A runtime directory for a machine with no real desktop.
pub fn runtime(sandbox: &Sandbox, name: &str) -> PathBuf {
    let runtime = sandbox.dir.join(name);
    fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
    runtime
}

/// The link's wire format, written out again rather than taken from the
/// crate, so a change to a frame or a message that is not made here on
/// purpose fails the tests that speak it.
pub mod wire {
    use std::io::{BufRead, Read};

    use serde::{Deserialize, Serialize};

    pub const HELLO: &str = r#"{"type":"hello","version":6}"#;

    /// The streams, by their byte.
    pub const CONTROL: u8 = 0;
    pub const CLIPBOARD: u8 = 1;
    pub const BULK: u8 = 2;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Request {
        Open {
            url: String,
        },
        Notify {
            text: String,
        },
        Status,
        Ping,
        Usage,
        Clipboard {
            clip: Clip,
        },
        Image {
            hash: [u8; 32],
            data: Vec<u8>,
        },
        Fetch {
            hash: [u8; 32],
        },
        Screenshot {
            image: Image,
        },
        Sample,
        MirrorHello {
            home: String,
        },
        MirrorPiece {
            repo: String,
            offset: u64,
            data: Vec<u8>,
        },
        Mirror {
            repo: Repo,
            bundle: u64,
        },
        MirrorStatus,
        MirrorFiles {
            repo: String,
            tree: String,
            changes: Vec<Change>,
        },
        MirrorProbe {
            path: String,
            hash: [u8; 32],
        },
        MirrorFolder {
            repo: String,
            tree: String,
            folder: String,
            changes: Vec<Change>,
        },
        MirrorManifest {
            repo: String,
            tree: String,
        },
        MirrorCaughtUp {
            repo: String,
            tree: String,
        },
        MirrorGone {
            repo: String,
        },
        MirrorWriting {
            writing: Vec<Writing>,
        },
        MirrorCompare {
            repo: String,
            branches: Vec<Ref>,
            trees: Vec<Since>,
            made: Vec<String>,
        },
        MirrorReturn {
            repo: String,
            bundle: u64,
            moves: Vec<Move>,
            trees: Vec<Returning>,
            made: Vec<Made>,
        },
        MirrorHandback {
            keep: Option<Keep>,
        },
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Keep {
        Laptop,
        Server,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Since {
        pub tree: String,
        pub head: String,
        pub branch: Option<String>,
        pub files: String,
        pub outside: Vec<Entry>,
        pub folders: Vec<Holding>,
        pub since: u64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Entry {
        pub path: String,
        pub mode: u32,
        pub oid: Option<String>,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Handback {
        pub compared: Option<Compared>,
        pub handed: Vec<Handed>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Compared {
        pub branches: Vec<Tip>,
        pub trees: Vec<Stood>,
        pub made: Vec<Place>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Place {
        pub tree: String,
        pub taken: Option<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Tip {
        pub name: String,
        pub oid: String,
        pub holds: bool,
        pub checked_out: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Stood {
        pub tree: String,
        pub missing: Option<String>,
        pub busy: Vec<Busy>,
        pub head: String,
        pub branch: Option<String>,
        pub files: String,
        pub changed: Vec<String>,
        pub folders: Vec<Holding>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Busy {
        pub pid: u32,
        pub command: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Move {
        pub name: String,
        pub from: String,
        pub to: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Returning {
        pub tree: String,
        pub head: String,
        pub branch: Option<String>,
        pub save: bool,
        pub aside: Vec<String>,
        pub since: Since,
        pub seen: Stood,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Made {
        pub tree: String,
        pub head: String,
        pub branch: Option<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Handed {
        pub tree: String,
        pub left: Option<String>,
        pub saved: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Manifest {
        pub head: String,
        pub files: Vec<Outside>,
        pub folders: Vec<Holding>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Outside {
        pub path: String,
        pub held: Option<Held>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Held {
        pub hash: [u8; 32],
        pub kind: Kind,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Kind {
        File,
        Exec,
        Link,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Holding {
        pub folder: String,
        pub files: Vec<Kept>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Kept {
        pub path: String,
        pub len: u64,
        pub hash: [u8; 32],
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Change {
        File {
            path: String,
            data: Vec<u8>,
            exec: bool,
        },
        Link {
            path: String,
            target: String,
        },
        Removed {
            path: String,
        },
        Append {
            path: String,
            offset: u64,
            data: Vec<u8>,
        },
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Length {
        pub path: String,
        pub len: u64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Repo {
        pub source: String,
        pub branches: Vec<Branch>,
        pub remotes: Vec<Remote>,
        pub trees: Vec<Tree>,
        pub tracking: Vec<Ref>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Ref {
        pub name: String,
        pub oid: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Branch {
        pub name: String,
        pub oid: String,
        pub upstream: Option<Upstream>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Upstream {
        pub remote: String,
        pub merge: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Remote {
        pub name: String,
        pub url: String,
        pub fetch: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Tree {
        pub path: String,
        pub branch: Option<String>,
        pub oid: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Have {
        pub source: String,
        pub oids: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct TreeStatus {
        pub path: String,
        pub branch: Option<String>,
        pub oid: String,
        pub state: TreeState,
        pub stale: bool,
        pub skipped: Vec<String>,
        pub caught_up: Option<u64>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum TreeState {
        InStep,
        Behind(u64),
        Copying,
        Waiting,
        Refused(String),
        Failed(String),
        TakenOver,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Clip {
        pub origin: String,
        pub stamp: u64,
        pub packed: bool,
        pub data: Vec<u8>,
        pub image: Option<Image>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Image {
        pub hash: [u8; 32],
        pub mime: String,
        pub size: u64,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Ack {
        pub error: Option<String>,
        pub laptop: Option<String>,
        pub connected_secs: Option<u64>,
        pub laptop_cpu_us: Option<u64>,
        pub relay_cpu_us: Option<u64>,
        pub link_bytes: Option<u64>,
        pub upgrade: Option<String>,
        pub missing: bool,
        pub image: Option<Vec<u8>>,
        pub holding: Option<Vec<Have>>,
        pub trees: Vec<TreeStatus>,
        pub mirror_cpu_us: Option<u64>,
        pub mirror_bytes: Option<u64>,
        pub lengths: Vec<Length>,
        pub manifest: Option<Box<Manifest>>,
        pub writing: Vec<Writing>,
        pub handback: Option<Box<Handback>>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Writing {
        pub repo: String,
        pub tree: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Message {
        Request { id: u64, request: Request },
        Ack { id: u64, ack: Ack },
    }

    /// A message on the control stream.
    pub fn frame(message: &Message) -> Vec<u8> {
        frame_on(CONTROL, message)
    }

    /// A message on `stream`, in 64 KiB chunks as the link sends a long one.
    pub fn frame_on(stream: u8, message: &Message) -> Vec<u8> {
        let payload = postcard::to_allocvec(message).unwrap();
        let chunks: Vec<&[u8]> = payload.chunks(64 * 1024).collect();
        let mut frames = Vec::new();
        for (i, chunk) in chunks.iter().enumerate() {
            let more = if i + 1 < chunks.len() { 0x80 } else { 0 };
            frames.push(stream | more);
            frames.extend((chunk.len() as u32).to_be_bytes());
            frames.extend(*chunk);
        }
        frames
    }

    /// Reads whole messages off a link, joining each one's chunks apart
    /// from those of a message on another stream sent between them.
    #[derive(Default)]
    pub struct Reader {
        partial: [Vec<u8>; 3],
    }

    impl Reader {
        /// The next whole message, or `None` when the link ends first.
        pub fn read(&mut self, reader: &mut impl Read) -> Option<Message> {
            loop {
                let mut head = [0u8; 5];
                reader.read_exact(&mut head).ok()?;
                let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
                let payload = &mut self.partial[usize::from(head[0] & 0x7f)];
                let start = payload.len();
                payload.resize(start + len, 0);
                reader.read_exact(&mut payload[start..]).ok()?;
                if head[0] & 0x80 == 0 {
                    let payload = std::mem::take(payload);
                    return Some(postcard::from_bytes(&payload).unwrap());
                }
            }
        }
    }

    /// Reads the hello line a side opens with, and checks it.
    pub fn expect_hello(reader: &mut impl BufRead) {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), HELLO);
    }
}
