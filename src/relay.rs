//! The server half: `relay`, which the laptop's `connect` runs over SSH, and
//! the commands (`open`, `status`) that reach the laptop through it.
//!
//! The relay owns a Unix socket only this user can open. Each connection to
//! it carries one [`Request`] line and gets one [`Ack`] line back. The relay
//! answers a status request itself and forwards the rest to the laptop over
//! the link on its stdin and stdout.

use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::config;
use crate::link::{self, Failed, Link};
use crate::protocol::{Ack, Request, check_url};

/// How often a replaced relay checks whether the socket is free to take back.
const RECLAIM_EVERY: Duration = Duration::from_secs(1);
/// How long a command and the relay wait on each other, beyond what the
/// laptop has to answer.
const RELAY_MARGIN: Duration = Duration::from_secs(1);

/// `tether.sock` in tether's runtime directory.
pub fn socket_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether.sock"))
}

/// Runs the relay until the laptop disconnects, which closes stdin.
pub fn relay(laptop: String) -> Result<()> {
    let path = socket_path()?;
    let dir = path.parent().context("socket path has no directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("could not create {}", dir.display()))?;

    let mut stdout = io::stdout();
    writeln!(stdout, "{}", link::hello())?;
    stdout.flush()?;
    // The laptop's hello, read on a thread so that a laptop whose tether
    // predates it, and so sends none, is given up on.
    let (hellos, hello) = mpsc::channel();
    thread::spawn(move || {
        let mut stdin = BufReader::new(io::stdin());
        let version = link::read_hello(&mut stdin);
        let _ = hellos.send((version, stdin));
    });
    let (link, upgrade, stdin) = match hello.recv_timeout(link::HELLO_TIMEOUT) {
        Ok((Ok(Some(link::VERSION)), stdin)) => {
            (Some(Link::start("relay", stdout)), None, Some(stdin))
        }
        Ok((Ok(Some(version)), stdin)) => (
            None,
            Some(link::mismatch(&laptop, "this server", Some(version))),
            Some(stdin),
        ),
        // The laptop left before saying hello.
        Ok((Ok(None) | Err(_), _)) => return Ok(()),
        // The thread still holds stdin, and gives it back at the end.
        Err(_) => (
            None,
            Some(link::mismatch(&laptop, "this server", None)),
            None,
        ),
    };

    // A newer relay replaces an older one, so the laptop that connected last
    // gets the tabs. The older relay keeps running for its laptop's proxy and
    // takes the socket back once the newer one has gone.
    let relay = Arc::new(Relay {
        laptop,
        since: Instant::now(),
        link,
        upgrade,
        socket: path.clone(),
        inode: AtomicU64::new(0),
    });
    // An older relay can take the path back between our removing and
    // binding it, so take it again.
    let mut bound = Ok(());
    for _ in 0..3 {
        let _ = fs::remove_file(&path);
        bound = relay.listen();
        if bound.is_ok() {
            break;
        }
    }
    bound?;
    let watching = Arc::clone(&relay);
    thread::spawn(move || {
        loop {
            thread::sleep(RECLAIM_EVERY);
            if !watching.socket.exists() {
                let _ = watching.listen();
            }
        }
    });

    // Until the laptop goes away. Without the link, the relay stays for the
    // ssh session it runs in, which carries the laptop's proxy.
    match (&relay.link, stdin) {
        (Some(link), Some(stdin)) => link.serve(stdin, |_| {
            Ack::error("the server does not take requests from the laptop")
        }),
        (_, Some(mut stdin)) => {
            let _ = io::copy(&mut stdin, &mut io::sink());
        }
        (_, None) => {
            if let Ok((_, mut stdin)) = hello.recv() {
                let _ = io::copy(&mut stdin, &mut io::sink());
            }
        }
    }

    // Remove the socket unless a newer relay has already replaced it.
    if fs::metadata(&path).is_ok_and(|m| m.ino() == relay.inode.load(Ordering::SeqCst)) {
        let _ = fs::remove_file(&path);
    }
    Ok(())
}

struct Relay {
    laptop: String,
    since: Instant,
    /// `None` when the laptop's tether cannot talk to this one.
    link: Option<Arc<Link>>,
    /// Why there is no link, naming the side to upgrade.
    upgrade: Option<String>,
    socket: PathBuf,
    /// The inode of the socket this relay last bound, to tell it from a
    /// newer relay's.
    inode: AtomicU64,
}

impl Relay {
    /// Binds the socket and serves each connection to it on its own thread.
    /// Fails when another relay bound it first.
    fn listen(self: &Arc<Self>) -> Result<()> {
        let listener = UnixListener::bind(&self.socket)
            .with_context(|| format!("could not listen on {}", self.socket.display()))?;
        fs::set_permissions(&self.socket, fs::Permissions::from_mode(0o600))?;
        self.inode
            .store(fs::metadata(&self.socket)?.ino(), Ordering::SeqCst);
        let relay = Arc::clone(self);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let relay = Arc::clone(&relay);
                thread::spawn(move || relay.serve(stream));
            }
        });
        Ok(())
    }

    fn serve(&self, stream: UnixStream) {
        let _ = stream.set_read_timeout(Some(RELAY_MARGIN));
        let mut line = String::new();
        let Ok(mut writer) = stream.try_clone() else {
            return;
        };
        if BufReader::new(stream).read_line(&mut line).is_err() {
            return;
        }
        let ack = match serde_json::from_str::<Request>(&line) {
            Ok(request) => self.handle(request),
            Err(err) => Ack::error(format!("bad request: {err}")),
        };
        let _ = writeln!(writer, "{}", serde_json::to_string(&ack).unwrap());
    }

    fn handle(&self, request: Request) -> Ack {
        if request == Request::Status {
            return Ack {
                laptop: Some(self.laptop.clone()),
                connected_secs: Some(self.since.elapsed().as_secs()),
                upgrade: self.upgrade.clone(),
                ..Ack::ok()
            };
        }
        let Some(link) = &self.link else {
            return Ack::error(self.upgrade.clone().unwrap_or_default());
        };
        let usage = request == Request::Usage;
        let ack = match link.request(request) {
            Ok(ack) => ack,
            Err(Failed::NoAnswer) => Ack::error("the laptop did not answer"),
            Err(Failed::Closed) => Ack::error("the laptop is no longer connected"),
            Err(Failed::TooLarge) => Ack::error("the request is too large to send"),
        };
        if usage && ack.error.is_none() {
            return Ack {
                relay_cpu_us: crate::bench::cpu_us(),
                link_bytes: Some(link.bytes()),
                ..ack
            };
        }
        ack
    }
}

/// Sends one request to the relay and returns its answer, or `None` when no
/// relay is running, which means no laptop is connected.
pub fn ask(request: &Request) -> Result<Option<Ack>> {
    let path = socket_path()?;
    let stream = match UnixStream::connect(&path) {
        Ok(stream) => stream,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Ok(None);
        }
        Err(err) => return Err(err).with_context(|| format!("could not reach {}", path.display())),
    };
    stream.set_read_timeout(Some(request.timeout() + RELAY_MARGIN))?;
    writeln!(&stream, "{}", serde_json::to_string(request)?)?;
    let mut line = String::new();
    BufReader::new(&stream)
        .read_line(&mut line)
        .context("the relay did not answer")?;
    if line.is_empty() {
        bail!("the relay closed the connection without answering");
    }
    Ok(Some(
        serde_json::from_str(&line).context("the relay's answer was not understood")?,
    ))
}

/// Sends a request the laptop acts on, failing with its reason if it did not.
pub fn send(request: Request) -> Result<()> {
    match ask(&request)? {
        None => bail!("no browser connected"),
        Some(Ack {
            error: Some(reason),
            ..
        }) => bail!("{reason}"),
        Some(_) => Ok(()),
    }
}

pub fn open(url: String) -> Result<()> {
    check_url(&url).map_err(anyhow::Error::msg)?;
    send(Request::Open { url })
}

pub fn notify(text: String) -> Result<()> {
    send(Request::Notify { text })
}

/// `tether status`: on the server, which laptop is connected; on the laptop,
/// whether it is connected to the server.
pub fn status() -> Result<()> {
    if let Some(ack) = ask(&Request::Status)? {
        let laptop = ack.laptop.unwrap_or_else(|| "a laptop".into());
        let since = ack.connected_secs.unwrap_or(0);
        println!("connected: {laptop}, for {}", duration(since));
        if let Some(upgrade) = ack.upgrade {
            println!("{upgrade}");
        }
        return Ok(());
    }
    crate::state::status()
}

/// A short human duration: "45s", "12m", "3h 5m", "2d 4h".
pub fn duration(secs: u64) -> String {
    let (d, h, m) = (secs / 86_400, secs / 3_600 % 24, secs / 60 % 60);
    match (d, h, m) {
        (0, 0, 0) => format!("{secs}s"),
        (0, 0, m) => format!("{m}m"),
        (0, h, m) => format!("{h}h {m}m"),
        (d, h, _) => format!("{d}d {h}h"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_reads_at_a_glance() {
        assert_eq!(duration(45), "45s");
        assert_eq!(duration(12 * 60 + 5), "12m");
        assert_eq!(duration(3 * 3600 + 5 * 60), "3h 5m");
        assert_eq!(duration(2 * 86_400 + 4 * 3600 + 59), "2d 4h");
    }
}
