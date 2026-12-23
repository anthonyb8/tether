//! `connect`: the laptop's one SSH connection to the server. It carries a
//! SOCKS proxy whose `localhost` is the server's, and the link to the
//! server's relay, whose requests (open a tab, show a notification) the
//! laptop acts on. It is kept up across sleep, network changes and server
//! restarts.

use std::io::{self, BufReader, Write};
use std::net::TcpListener;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::clipboard::Clipboard;
use crate::config::Settings;
use crate::debug;
use crate::laptop;
use crate::link::{self, Link};
use crate::mirror::laptop::Mirror;
use crate::state::{self, State};

/// A connection that stayed up this long was healthy, so the next drop starts
/// the backoff from the bottom again.
pub const STABLE: Duration = Duration::from_secs(30);

/// How often the time the last frame arrived from the server is written
/// down while the link is up: the time of the frame, never of the writing,
/// so a laptop waking from sleep does not count its wake as contact.
const CONTACT: Duration = Duration::from_secs(30);

/// How long `tether takeover` waits for the server to answer ssh, all told:
/// a server that is up answers far sooner, and one that accepted the
/// connection but then stalls must not hold the takeover up.
const PROBE: Duration = Duration::from_secs(10);

/// The exit status a shell gives a command it cannot find: here, a server
/// without tether installed.
const NOT_FOUND: i32 = 127;

/// The running ssh's pid, for the signal handler; 0 between connections.
static SSH_PID: AtomicI32 = AtomicI32::new(0);

pub fn connect(host: Option<String>) -> Result<()> {
    let settings = Settings::load(host)?;
    let me = laptop::hostname();
    stop_ssh_with_us();
    debug::clear_status();
    // For the life of the process, across connections, so a copy made while
    // reconnecting is still seen, and kept here.
    let clipboard = Clipboard::start(me.clone());
    let mirror = Mirror::start();
    #[cfg(target_os = "linux")]
    match crate::screenshots::folder(settings.screenshots.clone()) {
        Ok(dir) => crate::screenshots::watch(Arc::clone(&clipboard), dir),
        Err(err) => eprintln!("tether: screenshots will not be sent: {err:#}"),
    }
    let mut state = State {
        pid: std::process::id(),
        host: settings.host.clone(),
        port: settings.port,
        background: state::in_background(),
        connected_since: None,
        upgrade: None,
    };
    let mut relay = true;
    let mut backoff = Backoff::default();
    loop {
        ensure_port_free(settings.port)?;
        eprintln!(
            "tether: connecting to {}, SOCKS proxy on 127.0.0.1:{}",
            settings.host, settings.port
        );
        state.connected_since = None;
        state::write(&state);
        let started = Instant::now();
        let status = session(
            &settings,
            relay.then_some(me.as_str()),
            &state,
            &clipboard,
            &mirror,
        )?;
        state.connected_since = None;
        state::write(&state);
        if relay && status.code() == Some(NOT_FOUND) {
            // Keep the proxy, which needs nothing on the server, rather than
            // lose it too.
            eprintln!(
                "tether: tether is not installed on {}, so it cannot open tabs here; proxy only until tether connect is restarted",
                settings.host
            );
            relay = false;
            continue;
        }
        if started.elapsed() >= STABLE {
            backoff = Backoff::default();
        }
        let wait = backoff.next_wait();
        eprintln!(
            "tether: connection to {} ended ({status}); reconnecting in {}s",
            settings.host,
            wait.as_secs()
        );
        thread::sleep(wait);
    }
}

/// One ssh connection, from start to end. With `relay` (this laptop's
/// name), the server's relay runs over it and its requests are served.
fn session(
    settings: &Settings,
    relay: Option<&str>,
    state: &State,
    clipboard: &Arc<Clipboard>,
    mirror: &Arc<Mirror>,
) -> Result<ExitStatus> {
    let mut cmd = match relay {
        // A non-interactive SSH session often lacks the PATH entries
        // install.sh installs to, so name them.
        Some(me) => ssh(
            settings,
            Some(&format!(
                "sh -c 'PATH=\"$HOME/.local/bin:/usr/local/bin:$PATH\" exec tether relay --from {me}'"
            )),
        ),
        None => ssh(settings, None),
    };
    // The relay talks over ssh's stdin and stdout; without it, ssh needs
    // neither.
    if relay.is_some() {
        cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    let mut child = cmd
        .spawn()
        .context("could not run ssh; is OpenSSH installed?")?;
    SSH_PID.store(child.id() as i32, Ordering::SeqCst);

    // The proxy listening is the sign the connection is up: ssh opens it
    // only once it has logged in. From then the relay has a few seconds to
    // say hello; a tether from before the hello never does.
    let ended = Arc::new(AtomicBool::new(false));
    let (said_hello, hello) = mpsc::channel::<Option<String>>();
    let watcher = {
        let ended = Arc::clone(&ended);
        let mut state = state.clone();
        let host = settings.host.clone();
        thread::spawn(move || {
            while !proxy_up(state.port) {
                if ended.load(Ordering::SeqCst) {
                    return;
                }
                thread::sleep(Duration::from_millis(250));
            }
            state.connected_since = Some(state::now());
            state::write(&state);
            let upgrade = match hello.recv_timeout(link::HELLO_TIMEOUT) {
                Ok(upgrade) => upgrade,
                Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {
                    let upgrade = link::mismatch(&host, "this laptop", None);
                    eprintln!("tether: {upgrade}");
                    state.upgrade = Some(upgrade);
                    state::write(&state);
                    // A hello that comes late still brings the link up.
                    match hello.recv() {
                        Ok(upgrade) => upgrade,
                        Err(_) => return,
                    }
                }
            };
            if let Some(upgrade) = &upgrade {
                eprintln!("tether: {upgrade}");
            }
            state.upgrade = upgrade;
            state::write(&state);
        })
    };

    // Stopped on every way out of here, before the next connection.
    let debug = debug::Forward::start(settings);
    if relay.is_some() {
        serve(&mut child, settings, said_hello, clipboard, mirror);
    } else {
        drop(said_hello);
    }
    let status = child.wait()?;
    SSH_PID.store(0, Ordering::SeqCst);
    drop(debug);
    ended.store(true, Ordering::SeqCst);
    let _ = watcher.join();
    Ok(status)
}

/// Opens the link to the server's relay, and acts on each request it sends
/// until the connection ends. Tells `said_hello` once the relay has said
/// hello: `None` when the link is up, else why not.
fn serve(
    child: &mut Child,
    settings: &Settings,
    said_hello: Sender<Option<String>>,
    clipboard: &Arc<Clipboard>,
    mirror: &Arc<Mirror>,
) {
    let mut to_server = child.stdin.take().unwrap();
    let mut from_server = BufReader::new(child.stdout.take().unwrap());
    // ssh passes this on once it has logged in.
    if writeln!(to_server, "{}", link::hello())
        .and_then(|()| to_server.flush())
        .is_err()
    {
        return;
    }
    let Ok(Some(version)) = link::read_hello(&mut from_server) else {
        return;
    };
    if version != link::VERSION {
        let _ = said_hello.send(Some(link::mismatch(
            &settings.host,
            "this laptop",
            Some(version),
        )));
        // Keep reading, so the relay never blocks writing to a laptop that
        // will not answer.
        let _ = io::copy(&mut from_server, &mut io::sink());
        return;
    }
    let _ = said_hello.send(None);
    // Kept on disk for `tether takeover`, which may run after the server
    // and this process are both gone: the server's hello just arrived, and
    // after it each frame it sends.
    state::record_contact(state::now());
    let settings = settings.clone();
    let link = Link::start("laptop", to_server);
    let (up, down) = mpsc::channel::<()>();
    let contact = {
        let link = Arc::clone(&link);
        thread::spawn(move || {
            let mut written = 0;
            loop {
                let ended = !matches!(down.recv_timeout(CONTACT), Err(RecvTimeoutError::Timeout));
                let received = link.received();
                if received > written {
                    state::record_contact(received);
                    written = received;
                }
                if ended {
                    return;
                }
            }
        })
    };
    clipboard.connected(Some(Arc::clone(&link)));
    mirror.connected(Some(Arc::clone(&link)));
    let (serving, mirroring) = (Arc::clone(clipboard), Arc::clone(mirror));
    link.serve(from_server, move |request| {
        laptop::handle(request, &settings, &serving, &mirroring)
    });
    clipboard.connected(None);
    mirror.connected(None);
    drop(up);
    let _ = contact.join();
}

/// Makes a signal that ends connect (Ctrl-C, a closed terminal, kill, the
/// service stopping) end its ssh too, and the debug forward's. Otherwise ssh
/// can outlive it, holding the proxy port, for as long as the browser keeps
/// connections open.
fn stop_ssh_with_us() {
    extern "C" fn on_signal(signal: libc::c_int) {
        for pid in [&SSH_PID, &debug::SSH_PID] {
            let pid = pid.load(Ordering::SeqCst);
            if pid > 0 {
                // SAFETY: kill is async-signal-safe.
                unsafe { libc::kill(pid, libc::SIGTERM) };
            }
        }
        // SAFETY: _exit is async-signal-safe.
        unsafe { libc::_exit(128 + signal) };
    }
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        // SAFETY: on_signal only calls async-signal-safe functions.
        unsafe {
            libc::signal(signal, on_signal as *const () as libc::sighandler_t);
        }
    }
}

/// The ssh that carries the proxy and, given a remote command, the relay.
/// Keepalives notice a dead link (a laptop waking from sleep, a dropped
/// Wi-Fi) within about 30 seconds, and ExitOnForwardFailure makes a proxy
/// that cannot listen fail rather than connect without it. BatchMode keeps a
/// run with no terminal, such as a user service, from hanging on a password
/// prompt.
fn ssh(settings: &Settings, remote: Option<&str>) -> Command {
    let mut cmd = Command::new("ssh");
    if remote.is_none() {
        cmd.arg("-N");
    }
    cmd.args(["-D", &format!("127.0.0.1:{}", settings.port)])
        .args(["-o", "ExitOnForwardFailure=yes"])
        .args(["-o", "ServerAliveInterval=10"])
        .args(["-o", "ServerAliveCountMax=3"])
        .args(["-o", "ConnectTimeout=10"])
        .args(["-o", "BatchMode=yes"])
        .arg(&settings.host);
    if let Some(remote) = remote {
        cmd.arg(remote);
    }
    cmd
}

/// Whether `host` answers ssh now, as `tether takeover` asks before taking
/// over from it, with BatchMode as [`ssh`] has, so it never waits on a
/// prompt. A server that refuses to log in counts as down, as `tether
/// connect` could not reach it either, and so neither could the mirror.
///
/// It is given [`PROBE`] all told, its keepalives ending a link that goes
/// quiet sooner, and is killed past that, which counts as no answer.
pub fn answers(host: &str) -> bool {
    let child = Command::new("ssh")
        .args(["-o", "ConnectTimeout=5"])
        .args(["-o", "ServerAliveInterval=2"])
        .args(["-o", "ServerAliveCountMax=2"])
        .args(["-o", "BatchMode=yes"])
        .args([host, "true"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    let Ok(mut child) = child else {
        return false;
    };
    let deadline = Instant::now() + PROBE;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return status.success(),
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
        }
    }
}

/// Whether something accepts connections on the proxy port, which on the
/// laptop means a `tether connect` is up.
pub fn proxy_up(port: u16) -> bool {
    std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
}

/// Refuses a proxy port something else holds, most often another `tether
/// connect`, rather than retrying a forward that can never succeed.
fn ensure_port_free(port: u16) -> Result<()> {
    if TcpListener::bind(("127.0.0.1", port)).is_err() {
        bail!(
            "127.0.0.1:{port} is in use, likely by another tether connect; stop it or set TETHER_PORT"
        );
    }
    Ok(())
}

/// Waits between reconnects: 1 s, doubling to a 30 s ceiling.
#[derive(Default)]
pub struct Backoff {
    attempts: u32,
}

impl Backoff {
    const CEILING: Duration = Duration::from_secs(30);

    pub fn next_wait(&mut self) -> Duration {
        let wait = Duration::from_secs(1 << self.attempts.min(5)).min(Self::CEILING);
        self.attempts += 1;
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_to_a_ceiling() {
        let mut backoff = Backoff::default();
        let waits: Vec<u64> = (0..8).map(|_| backoff.next_wait().as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30, 30]);
    }
}
