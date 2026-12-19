//! The server half: `relay`, which the laptop's `connect` runs over SSH, and
//! the commands (`open`, `status`) that reach the laptop through it.
//!
//! Each relay joins the hub ([`crate::hub`]), which serves every connected
//! laptop at once. The relay bridges the two links: the hub's requests go to
//! its laptop over the link on its stdin and stdout, and the laptop's go to
//! the hub.

use std::io::{self, BufRead, BufReader, Write};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::hub;
use crate::link::{self, Link};
use crate::protocol::{Ack, Request, check_url};

/// How long a relay waits before joining the hub again after losing it.
const REJOIN_AFTER: Duration = Duration::from_secs(1);

/// Runs the relay until the laptop disconnects, which closes stdin.
pub fn relay(laptop: String) -> Result<()> {
    let since = Instant::now();
    let mut stdout = io::stdout();
    writeln!(stdout, "{}", link::hello())?;
    stdout.flush()?;
    crate::standin::install();
    // The laptop's hello, read on a thread so that a laptop whose tether
    // predates it, and so sends none, is given up on.
    let (hellos, hello) = mpsc::channel();
    thread::spawn(move || {
        let mut stdin = BufReader::new(io::stdin());
        let version = link::read_hello(&mut stdin);
        let _ = hellos.send((version, stdin));
    });
    let (to_laptop, upgrade, stdin) = match hello.recv_timeout(link::HELLO_TIMEOUT) {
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

    // A laptop whose tether cannot talk to this one still joins, so status
    // names it and the side to upgrade.
    let to_hub: Arc<Mutex<Option<Arc<Link>>>> = Arc::default();
    {
        let to_hub = Arc::clone(&to_hub);
        let to_laptop = to_laptop.clone();
        thread::spawn(move || bridge(&laptop, since, upgrade, to_laptop.as_ref(), &to_hub));
    }

    // Until the laptop goes away, which ends the process and so the relay's
    // place in the hub. Without the link, the relay stays for the ssh session
    // it runs in, which carries the laptop's proxy.
    match (&to_laptop, stdin) {
        (Some(link), Some(stdin)) => link.serve(stdin, move |request| {
            let hub = to_hub.lock().unwrap().clone();
            match hub {
                Some(hub) => hub::answer(hub.request(request), "the server's tether hub"),
                None => Ack::error("the server's tether hub is not running"),
            }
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
    Ok(())
}

/// Keeps the relay joined to the hub, joining again whenever the hub goes
/// away, and passes the hub's requests to the laptop.
fn bridge(
    laptop: &str,
    since: Instant,
    upgrade: Option<String>,
    to_laptop: Option<&Arc<Link>>,
    to_hub: &Mutex<Option<Arc<Link>>>,
) {
    // Said once, not every REJOIN_AFTER, while the hub cannot be reached.
    let mut last_error = String::new();
    loop {
        match hub::join(laptop, since.elapsed(), upgrade.clone()) {
            Ok((hub, stream)) => {
                last_error.clear();
                *to_hub.lock().unwrap() = Some(Arc::clone(&hub));
                let to_laptop = to_laptop.cloned();
                let upgrade = upgrade.clone();
                hub.serve(stream, move |request| {
                    forward(to_laptop.as_ref(), upgrade.as_deref(), request)
                });
                *to_hub.lock().unwrap() = None;
            }
            Err(err) => {
                let err = format!("{err:#}");
                if err != last_error {
                    eprintln!("tether relay: {err}");
                    last_error = err;
                }
            }
        }
        thread::sleep(REJOIN_AFTER);
    }
}

/// Passes one of the hub's requests to the laptop.
fn forward(to_laptop: Option<&Arc<Link>>, upgrade: Option<&str>, request: Request) -> Ack {
    let Some(link) = to_laptop else {
        return Ack::error(upgrade.unwrap_or_default());
    };
    let usage = request == Request::Usage;
    let _charge = request.is_mirror().then(crate::bench::Charge::start);
    let ack = hub::answer(link.request(request), "the laptop");
    if usage && ack.error.is_none() {
        return Ack {
            relay_cpu_us: crate::bench::idle_cpu_us(),
            link_bytes: Some(link.bytes()),
            mirror_cpu_us: Some(ack.mirror_cpu_us.unwrap_or(0) + crate::bench::mirror_cpu_us()),
            mirror_bytes: Some(link.mirror_bytes()),
            ..ack
        };
    }
    ack
}

/// Sends one request to the hub and returns every answer it gives, which is
/// none when no laptop is connected or no hub is running.
pub fn answers(request: &Request) -> Result<Vec<Ack>> {
    let path = hub::socket_path()?;
    let Some(stream) = hub::connect(&path)? else {
        return Ok(Vec::new());
    };
    stream.set_read_timeout(Some(request.timeout() + hub::MARGIN))?;
    writeln!(&stream, "{}", serde_json::to_string(request)?)?;
    let mut acks = Vec::new();
    for line in BufReader::new(&stream).lines() {
        let line = line.context("the hub did not answer")?;
        acks.push(serde_json::from_str(&line).context("the hub's answer was not understood")?);
    }
    Ok(acks)
}

/// Sends one request to the laptop that connected last and returns its
/// answer, or `None` when no laptop is connected.
pub fn ask(request: &Request) -> Result<Option<Ack>> {
    Ok(answers(request)?.into_iter().next())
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

/// `tether status`: on the server, each connected laptop, the newest first;
/// on the laptop, whether it is connected to the server.
pub fn status() -> Result<()> {
    let acks = answers(&Request::Status)?;
    if acks.is_empty() {
        return crate::state::status();
    }
    for ack in acks {
        let laptop = ack.laptop.unwrap_or_else(|| "a laptop".into());
        let since = ack.connected_secs.unwrap_or(0);
        println!("connected: {laptop}, for {}", duration(since));
        if let Some(upgrade) = ack.upgrade {
            println!("{upgrade}");
        }
        for writing in ack.writing {
            println!(
                "{laptop} has taken over {}; work in it on this server blocks handing it back",
                writing.tree
            );
        }
    }
    // A hub answered, so this is the server.
    println!("{}", crate::standin::status());
    Ok(())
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
