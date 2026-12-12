//! Runs the built tether as a user does, with stand-ins for the programs it
//! drives (`tailscale`, `ssh`) first on PATH. Each stand-in records its
//! arguments, one call per line, for the test to check.

#![allow(dead_code)] // each test binary uses its own part of this

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};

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
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tether"));
        // The runtime directory too: without one, tether falls back to
        // /run/user/<uid>, where the real relay's socket and the real
        // connect's state live.
        cmd.args(args)
            .env("PATH", path)
            .env("HOME", &self.dir)
            .env("XDG_RUNTIME_DIR", self.dir.join("run"))
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("TETHER_HOST")
            .env_remove("TETHER_PORT");
        cmd
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.tether(args).output().unwrap()
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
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

    pub const HELLO: &str = r#"{"type":"hello","version":2}"#;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Request {
        Open { url: String },
        Notify { text: String },
        Status,
        Ping,
        Usage,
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
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Message {
        Request { id: u64, request: Request },
        Ack { id: u64, ack: Ack },
    }

    /// A small message as one frame on the control stream.
    pub fn frame(message: &Message) -> Vec<u8> {
        let payload = postcard::to_allocvec(message).unwrap();
        let mut frame = vec![0];
        frame.extend((payload.len() as u32).to_be_bytes());
        frame.extend(payload);
        frame
    }

    /// The next whole message, joining its chunks, or `None` when the
    /// stream ends first.
    pub fn read(reader: &mut impl Read) -> Option<Message> {
        let mut payload = Vec::new();
        loop {
            let mut head = [0u8; 5];
            reader.read_exact(&mut head).ok()?;
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let start = payload.len();
            payload.resize(start + len, 0);
            reader.read_exact(&mut payload[start..]).ok()?;
            if head[0] & 0x80 == 0 {
                return Some(postcard::from_bytes(&payload).unwrap());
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
