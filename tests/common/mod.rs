//! Runs the built tether as a user does, with stand-ins for the programs it
//! drives (`tailscale`, `ssh`) first on PATH. Each stand-in records its
//! arguments, one call per line, for the test to check.

#![allow(dead_code)] // each test binary uses its own part of this

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};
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
        // images.
        cmd.args(args)
            .env("PATH", path)
            .env("HOME", &self.dir)
            .env("XDG_RUNTIME_DIR", self.dir.join("run"))
            .env_remove("INVOCATION_ID")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("TETHER_HOST")
            .env_remove("TETHER_PORT");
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

/// The link's wire format, written out again rather than taken from the
/// crate, so a change to a frame or a message that is not made here on
/// purpose fails the tests that speak it.
pub mod wire {
    use std::io::{BufRead, Read};

    use serde::{Deserialize, Serialize};

    pub const HELLO: &str = r#"{"type":"hello","version":4}"#;

    /// The streams, by their byte.
    pub const CONTROL: u8 = 0;
    pub const CLIPBOARD: u8 = 1;
    pub const BULK: u8 = 2;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Request {
        Open { url: String },
        Notify { text: String },
        Status,
        Ping,
        Usage,
        Clipboard { clip: Clip },
        Image { hash: [u8; 32], data: Vec<u8> },
        Fetch { hash: [u8; 32] },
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
