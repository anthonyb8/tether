//! The debug forward: with `debug_port` set, the tether browser listens for
//! the Chrome DevTools Protocol on that port of the laptop's loopback, and an
//! ssh of its own carries the port to the server's loopback, where a browser
//! MCP can drive the window.
//!
//! It is a second ssh, not another `-R` on the main one, since the main one
//! has ExitOnForwardFailure for its proxy: a port already taken on the server
//! would take the proxy and the relay down with it. It runs only while the
//! main connection is up, and the server needs no tether for it.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::Result;

use crate::browser;
use crate::config::{self, Settings};
use crate::connect::{Backoff, STABLE, proxy_up};

/// What the server says once the port is forwarded, and when it is forwarded
/// to more than loopback. Matched at the end of a line, as a shell profile
/// may print something first.
const UP: &str = "tether-debug-up";
const EXPOSED: &str = "tether-debug-exposed";

/// How often the laptop sends the server a line to say it is still there, and
/// how long the server hears none before it ends the connection: as long as
/// the laptop's own ssh takes to notice a dead link.
const HEARTBEAT: Duration = Duration::from_secs(10);
const SILENCE: Duration = Duration::from_secs(30);

/// The running debug ssh's pid, for connect's signal handler; 0 without one.
pub static SSH_PID: AtomicI32 = AtomicI32::new(0);

/// Set once the server has opened the port to more than loopback. It would
/// again, however briefly, at every try, so there are no more until connect is
/// restarted.
static GAVE_UP: AtomicBool = AtomicBool::new(false);

/// The debug forward of one main connection, stopped when dropped.
pub struct Forward {
    events: Sender<Event>,
    thread: Option<JoinHandle<()>>,
}

enum Event {
    /// The server listens on the port.
    Up,
    /// The server listens on the port on every address.
    Exposed,
    /// A line ssh printed to stderr.
    Said(String),
    /// ssh exited.
    Ended,
    /// The main connection ended.
    Stop,
}

impl Forward {
    /// Forwards the debug port once the main connection's proxy is up, and
    /// again whenever the forward drops; `None` when `debug_port` is unset or
    /// the browser cannot be debugged.
    pub fn start(settings: &Settings) -> Option<Forward> {
        let port = settings.debug_port?;
        if let Err(err) = browser::check_debuggable(settings) {
            write_status(&format!("off: {err:#}"));
            return None;
        }
        // The status still says why.
        if GAVE_UP.load(Ordering::SeqCst) {
            return None;
        }
        write_status("off: connecting");
        let settings = settings.clone();
        let (events, received) = mpsc::channel();
        let thread = {
            let events = events.clone();
            thread::spawn(move || run(&settings, port, &events, &received))
        };
        Some(Forward {
            events,
            thread: Some(thread),
        })
    }
}

impl Drop for Forward {
    fn drop(&mut self) {
        let _ = self.events.send(Event::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(settings: &Settings, port: u16, events: &Sender<Event>, received: &Receiver<Event>) {
    // After the main ssh, so a forward in ~/.ssh/config that both would open
    // goes to the main one, whose failure would cost the proxy.
    while !proxy_up(settings.port) {
        if stopped_within(received, Duration::from_millis(250)) {
            return;
        }
    }
    let mut backoff = Backoff::default();
    let mut said = String::new();
    loop {
        let started = Instant::now();
        let Some(why) = forward(settings, port, events, received) else {
            return;
        };
        if started.elapsed() >= STABLE {
            backoff = Backoff::default();
        }
        // Once per reason, not once per try, since a port in use stays so.
        if said != why {
            eprintln!("tether: debug port not forwarded: {why}");
            said.clone_from(&why);
        }
        write_status(&format!("off: {why}"));
        if GAVE_UP.load(Ordering::SeqCst) || stopped_within(received, backoff.next_wait()) {
            return;
        }
    }
}

/// Whether the main connection ends within `wait`.
fn stopped_within(received: &Receiver<Event>, wait: Duration) -> bool {
    let deadline = Instant::now() + wait;
    loop {
        match received.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(Event::Stop) | Err(RecvTimeoutError::Disconnected) => return true,
            Err(RecvTimeoutError::Timeout) => return false,
            Ok(_) => {}
        }
    }
}

/// One debug ssh, from start to end. Returns why it ended, or `None` when the
/// main connection did and it was stopped.
fn forward(
    settings: &Settings,
    port: u16,
    events: &Sender<Event>,
    received: &Receiver<Event>,
) -> Option<String> {
    let mut child = match ssh(settings, port).spawn() {
        Ok(child) => child,
        Err(err) => return Some(format!("could not run ssh: {err}")),
    };
    SSH_PID.store(child.id() as i32, Ordering::SeqCst);
    let mut to_server = child.stdin.take().unwrap();
    let (stdout, stderr) = (child.stdout.take().unwrap(), child.stderr.take().unwrap());
    let to = events.clone();
    thread::spawn(move || {
        each_line(stdout, |line| {
            let event = if line.ends_with(UP) {
                Event::Up
            } else if line.ends_with(EXPOSED) {
                Event::Exposed
            } else {
                return;
            };
            let _ = to.send(event);
        });
    });
    let to = events.clone();
    thread::spawn(move || {
        each_line(stderr, |line| {
            let _ = to.send(Event::Said(line.to_owned()));
        });
        let _ = to.send(Event::Ended);
    });

    let host = &settings.host;
    let refused = format!("remote port forwarding failed for listen port {port}");
    let mut why = None;
    let mut last = None;
    let mut beat = Instant::now() + HEARTBEAT;
    let stopped = loop {
        match received.recv_timeout(beat.saturating_duration_since(Instant::now())) {
            Err(RecvTimeoutError::Timeout) => {
                // A failure means ssh is ending, which Ended says.
                let _ = to_server.write_all(b"\n");
                beat = Instant::now() + HEARTBEAT;
            }
            Ok(Event::Up) => {
                eprintln!("tether: debug port forwarded to 127.0.0.1:{port} on {host}");
                write_status(&format!(
                    "up: http://127.0.0.1:{port} on {host} drives the tether browser"
                ));
                last = None;
            }
            Ok(Event::Exposed) => {
                GAVE_UP.store(true, Ordering::SeqCst);
                why = Some(format!(
                    "{host}'s sshd has GatewayPorts yes, which would open port {port} to its network; set it to no or clientspecified, then restart tether connect"
                ));
            }
            Ok(Event::Said(line)) if line.contains(&refused) => {
                why = Some(format!(
                    "{host} would not listen on 127.0.0.1:{port}; it is likely in use there (see ss -ltn on {host}), else its SSH server does not allow remote forwarding"
                ));
            }
            Ok(Event::Said(line)) => last = Some(line),
            Ok(Event::Ended) => break false,
            Ok(Event::Stop) | Err(RecvTimeoutError::Disconnected) => break true,
        }
    };
    if stopped {
        let _ = child.kill();
    }
    let status = child.wait();
    SSH_PID.store(0, Ordering::SeqCst);
    if stopped {
        return None;
    }
    why.or(last).or_else(|| {
        Some(match status {
            Ok(status) => format!("its ssh ended ({status})"),
            Err(err) => format!("its ssh ended ({err})"),
        })
    })
}

/// Calls `each` with every line of `from` that is not blank, until it closes.
fn each_line(from: impl Read, mut each: impl FnMut(&str)) {
    let mut from = BufReader::new(from);
    let mut line = Vec::new();
    while from.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
        let text = String::from_utf8_lossy(&line);
        if !text.trim().is_empty() {
            each(text.trim());
        }
        line.clear();
    }
}

/// The ssh that carries the port, on loopback at both ends.
///
/// ExitOnForwardFailure is this ssh's own, and makes a port the server will
/// not open an error with a reason. ControlPath=none keeps a `ControlMaster`
/// in ~/.ssh/config from handing the forward to the main ssh, or the main
/// ssh's connection to this one.
fn ssh(settings: &Settings, port: u16) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args(["-R", &format!("127.0.0.1:{port}:127.0.0.1:{port}")])
        .args(["-o", "ExitOnForwardFailure=yes"])
        .args(["-o", "ControlMaster=no"])
        .args(["-o", "ControlPath=none"])
        .args(["-o", "ServerAliveInterval=10"])
        .args(["-o", "ServerAliveCountMax=3"])
        .args(["-o", "ConnectTimeout=10"])
        .args(["-o", "BatchMode=yes"])
        .arg(&settings.host)
        .arg(remote(port, SILENCE))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

/// What runs on the server while the port is forwarded. sshd has opened the
/// port by the time it starts, so its first line is the sign the forward is
/// up.
///
/// sshd's `GatewayPorts yes` opens the port on every address whatever the
/// client asks for, so it first looks for that, in Linux's list of listening
/// sockets, and ends the connection if so.
///
/// Then it listens for the laptop's heartbeat, and without one for `silence`
/// ends the connection by stopping the sshd process that serves it, its own
/// nearest ancestor of that name. A laptop back from sleep or on another
/// Wi-Fi can have a new address, from which it cannot close its old
/// connection, and an sshd left waiting holds the port against the new one
/// for a quarter of an hour or more. Without `timeout`, as on macOS, it sends
/// a line of its own instead, which at least has TCP notice in that time.
fn remote(port: u16, silence: Duration) -> String {
    let silence = silence.as_secs();
    format!(
        "sh -c '\
         if grep -qsE \" 0+:{port:04X} 0+:0000 0A \" /proc/net/tcp /proc/net/tcp6; then echo {EXPOSED}; exit 1; fi; \
         echo {UP}; \
         if ! command -v timeout >/dev/null; then while sleep 10 && echo; do :; done; exit; fi; \
         while timeout {silence} sh -c \"read -r beat\"; do :; done; \
         p=$$; \
         while p=$(ps -o ppid= -p $p | tr -d \" \"); [ \"${{p:-0}}\" -gt 1 ]; do \
         case $(ps -o comm= -p $p) in *sshd*) kill $p; exit;; esac; \
         done'"
    )
}

/// Where the state of the forward is kept for `tether status`.
fn status_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether-debug"))
}

/// Records whether the forward is up, or why not. A failure costs only
/// `status` its answer.
fn write_status(status: &str) {
    if let Ok(path) = status_path() {
        let _ = std::fs::write(path, status);
    }
}

/// Forgets what an earlier connect recorded, so one without `debug_port`
/// reports nothing.
pub fn clear_status() {
    if let Ok(path) = status_path() {
        let _ = std::fs::remove_file(path);
    }
}

/// Whether the debug forward is up, or why not, as `tether status` says it
/// while connect runs; `None` when connect has no `debug_port`.
pub fn status_line() -> Option<String> {
    let status = std::fs::read_to_string(status_path().ok()?).ok()?;
    Some(format!("debug port: {}", status.trim()))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::PermissionsExt;

    /// A laptop back on another address cannot reach its old connection to
    /// close it, so the server has to, or its sshd keeps the port.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_laptop_gone_silent_has_its_connection_ended_by_the_server() {
        // A stand-in for the connection's own sshd, which runs the command
        // and, as a real one with a dead peer does, outlives it.
        let dir = std::env::temp_dir().join(format!("tether-debug-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sshd = dir.join("sshd-session");
        std::fs::write(&sshd, "#!/bin/sh\nsh -c \"$1\"\nexec sleep 20\n").unwrap();
        std::fs::set_permissions(&sshd, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut session = Command::new(&sshd)
            .arg(remote(9, Duration::from_secs(1)))
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut laptop = session.stdin.take().unwrap();
        for _ in 0..8 {
            laptop.write_all(b"\n").unwrap();
            thread::sleep(Duration::from_millis(250));
        }
        let while_heard = session.try_wait().unwrap();

        // Silent from here, its end still open.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut ended = None;
        while ended.is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
            ended = session.try_wait().unwrap();
        }
        let _ = session.kill();
        let _ = session.wait();
        let _ = std::fs::remove_dir_all(&dir);

        assert_eq!(while_heard, None, "ended while the laptop was there");
        assert!(ended.is_some(), "still up with the laptop gone");
    }
}
