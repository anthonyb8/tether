//! The hub: one process on the server that serves every connected laptop at
//! once.
//!
//! It owns `tether.sock` in tether's runtime directory. Every connection to
//! it opens with one JSON line:
//!
//! - a [`Request`] from a command on the server (`open`, `status`, ...),
//!   answered with one [`Ack`] line per laptop it reached, which is none when
//!   no laptop is connected, and every connected one for a status request;
//! - a [`Join`] from a laptop's `tether relay`, after which both sides speak
//!   the link's frames ([`crate::link`]) until the relay leaves, so either can
//!   send the other requests;
//! - a [`Board`] request from a clipboard stand-in on the server
//!   ([`crate::standin`]), answered with one [`Answer`] line and the bytes
//!   it names, as a copy is sent with its bytes after the line.
//!
//! It also holds the shared clipboard's current item: what a laptop, or a
//! program on the server, copies comes here, and when it is newer than the
//! item held, it replaces it and goes on to every other connected laptop
//! ([`crate::clipboard`]). The bytes of every image copied are kept here
//! ([`crate::images`]), for the server to paste and the laptops to fetch,
//! and each screenshot a laptop takes is saved in `~/Screenshots`
//! ([`crate::screenshots`]). It mirrors the server's trees to each laptop
//! that has the mirror on ([`crate::mirror`]).
//!
//! In production it runs as a systemd user service, started on demand by its
//! socket, which the first relay sets up. Without systemd it is started by the
//! relay as a detached process, and binds the socket itself. Either way it
//! exits shortly after the last laptop leaves, so nothing is left running.

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::clipboard::{self, TEXT};
use crate::images::{self, MAX_IMAGE, Store};
use crate::link::{Failed, Link, MAX_MESSAGE};
use crate::protocol::{Ack, Blob, Clip, Hash, Image, Request, Writing};
use crate::standin::{Answer, Board};
use crate::{bench, config, screenshots, service, spawn};

/// How long a command and the hub wait on each other, beyond what the
/// laptop has to answer.
pub const MARGIN: Duration = Duration::from_secs(1);
/// How long the hub stays once no laptop is connected, so a laptop that
/// reconnects at once finds it still there.
const GRACE: Duration = Duration::from_secs(2);
/// How long a relay waits for a hub it started to listen.
const START_TIMEOUT: Duration = Duration::from_secs(3);

const SOCKET_UNIT: &str = "tether-hub.socket";
const SERVICE_UNIT: &str = "tether-hub.service";

/// Why the server mirrors nothing: off on macOS, or its settings unread,
/// which the hub said when it started.
const MIRROR_OFF: &str = if cfg!(target_os = "linux") {
    "the server's ~/.config/tether/mirror.toml could not be read; see the hub's log"
} else {
    "trees are mirrored only from a Linux server"
};

/// `tether.sock` in tether's runtime directory.
pub fn socket_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether.sock"))
}

/// The line a relay opens its connection with,
/// `{"join":{"laptop":"mac","connected_ms":0,"upgrade":null}}`.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Join {
    Join {
        laptop: String,
        /// How long the laptop has been connected, so a relay that joins a
        /// restarted hub keeps its place in the order and its time in status.
        connected_ms: u64,
        /// Why the laptop's tether cannot talk to this one, if it cannot.
        upgrade: Option<String>,
    },
}

/// `tether hub`: serves every relay that joins, until shortly after the last
/// has left.
pub fn hub() -> Result<()> {
    let path = socket_path()?;
    // systemd binds the socket and passes it in; started any other way, the
    // hub binds it, holding a lock so two hubs started at once cannot take
    // the socket from each other.
    let (listener, bound) = match activated() {
        Some(listener) => (listener, None),
        None => match bind(&path)? {
            Some((listener, lock)) => (listener, Some(lock)),
            None => return Ok(()),
        },
    };

    let images = Store::hub()
        .inspect_err(|err| eprintln!("tether hub: images will not be shared: {err:#}"))
        .ok();
    #[cfg(target_os = "linux")]
    let mirror = crate::mirror::Settings::load()
        .and_then(|settings| crate::mirror::server::Server::new(settings.roots, settings.folders))
        .inspect_err(|err| eprintln!("tether hub: trees will not be mirrored: {err:#}"))
        .ok()
        .map(Arc::new);
    let hub = Arc::new(Hub {
        laptops: Mutex::new(Vec::new()),
        changed: Condvar::new(),
        binary: Binary::now(),
        clipboard: Mutex::new(None),
        images,
        me: crate::laptop::hostname(),
        #[cfg(target_os = "linux")]
        mirror,
    });
    let serving = Arc::clone(&hub);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let hub = Arc::clone(&serving);
            thread::spawn(move || hub.serve(stream));
        }
    });

    // Until no laptop has been connected for GRACE, counting from the start,
    // as a hub systemd starts for a command finds none.
    let mut laptops = hub.laptops.lock().unwrap();
    let mut empty_since = Instant::now();
    loop {
        if laptops.is_empty() {
            let left = GRACE.saturating_sub(empty_since.elapsed());
            if left.is_zero() {
                break;
            }
            laptops = hub.changed.wait_timeout(laptops, left).unwrap().0;
        } else {
            laptops = hub.changed.wait(laptops).unwrap();
            empty_since = Instant::now();
        }
    }
    // A socket systemd passed in is systemd's to keep, so it can start the
    // hub again on the next connection.
    if bound.is_some() {
        let _ = fs::remove_file(&path);
    }
    Ok(())
}

/// The listening socket systemd passed in, if it started this process.
fn activated() -> Option<UnixListener> {
    let pid: u32 = std::env::var("LISTEN_PID").ok()?.parse().ok()?;
    let fds: u32 = std::env::var("LISTEN_FDS").ok()?.parse().ok()?;
    if pid != std::process::id() || fds < 1 {
        return None;
    }
    // SAFETY: systemd passes its sockets from fd 3 (SD_LISTEN_FDS_START) up,
    // and nothing else in this process has taken that fd.
    Some(unsafe { UnixListener::from_raw_fd(3) })
}

/// Binds the socket at `path`, or returns `None` when another hub serves it
/// or is starting to.
fn bind(path: &Path) -> Result<Option<(UnixListener, File)>> {
    let dir = path.parent().context("socket path has no directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("could not create {}", dir.display()))?;
    let lock_path = dir.join("tether-hub.lock");
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("could not open {}", lock_path.display()))?;
    // SAFETY: the fd is open for as long as `lock` lives.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Ok(None);
    }
    // One from systemd needs no lock.
    if UnixStream::connect(path).is_ok() {
        return Ok(None);
    }
    // Left by a hub that did not exit cleanly.
    let _ = fs::remove_file(path);
    let listener = UnixListener::bind(path)
        .with_context(|| format!("could not listen on {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(Some((listener, lock)))
}

struct Hub {
    /// In the order they connected; the last gets the tabs.
    laptops: Mutex<Vec<Laptop>>,
    /// Signalled when a laptop joins or leaves.
    changed: Condvar,
    /// The tether binary this hub started from.
    binary: Option<Binary>,
    /// The newest item copied on any laptop or on the server, only the one,
    /// which a laptop gets as it joins.
    clipboard: Mutex<Option<Arc<Clip>>>,
    /// The bytes of every image copied, `None` when tether's cache
    /// directory cannot hold them.
    images: Option<Store>,
    /// The server's name, as the origin of what is copied on it.
    me: String,
    /// The mirror, `None` when its settings cannot be read.
    #[cfg(target_os = "linux")]
    mirror: Option<Arc<crate::mirror::server::Server>>,
}

/// Which file a tether binary is, to notice when an upgrade replaces it.
#[derive(PartialEq, Eq)]
struct Binary {
    path: PathBuf,
    dev: u64,
    ino: u64,
    mtime: i64,
}

impl Binary {
    /// The binary installed where this process started from.
    fn now() -> Option<Binary> {
        Binary::at(std::env::current_exe().ok()?)
    }

    fn at(path: PathBuf) -> Option<Binary> {
        let meta = fs::metadata(&path).ok()?;
        Some(Binary {
            dev: meta.dev(),
            ino: meta.ino(),
            mtime: meta.mtime(),
            path,
        })
    }

    /// Whether another binary has been installed in this one's place. One
    /// that has gone is not replaced: there is nothing to restart into.
    fn replaced(&self) -> bool {
        Binary::at(self.path.clone()).is_some_and(|now| now != *self)
    }
}

struct Laptop {
    name: String,
    since: Instant,
    upgrade: Option<String>,
    /// To its relay.
    link: Arc<Link>,
}

impl Hub {
    fn serve(self: &Arc<Self>, stream: UnixStream) {
        let _ = stream.set_read_timeout(Some(MARGIN));
        let Ok(mut writer) = stream.try_clone() else {
            return;
        };
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() {
            return;
        }
        if let Ok(Join::Join {
            laptop,
            connected_ms,
            upgrade,
        }) = serde_json::from_str(&line)
        {
            // A hub lives as long as any laptop is connected, which can be
            // for good, so it would keep running the tether it started from
            // across upgrades, and a newer relay's requests would go
            // unanswered. Once tether is replaced, the hub exits; every relay
            // joins again within REJOIN_AFTER, starting the new tether.
            if self.binary.as_ref().is_some_and(Binary::replaced) {
                eprintln!("tether hub: tether was upgraded; exiting so the new one takes over");
                std::process::exit(0);
            }
            if writer.set_read_timeout(None).is_ok() {
                let since = Instant::now()
                    .checked_sub(Duration::from_millis(connected_ms))
                    .unwrap_or_else(Instant::now);
                self.join(laptop, since, upgrade, writer, reader);
            }
            return;
        }
        if let Ok(board) = serde_json::from_str::<Board>(&line) {
            let answer = self.board(board, &mut reader);
            let _ = writeln!(writer, "{}", serde_json::to_string(&answer.0).unwrap())
                .and_then(|()| writer.write_all(&answer.1));
            return;
        }
        let acks = match serde_json::from_str::<Request>(&line) {
            Ok(Request::Status) => self.status(),
            Ok(Request::MirrorStatus) => self.mirror_status(),
            Ok(Request::MirrorProbe { path, hash }) => vec![self.mirror_probe(&path, &hash)],
            Ok(request) => self.forward(request).into_iter().collect(),
            Err(err) => vec![Ack::error(format!("bad request: {err}"))],
        };
        for ack in acks {
            if writeln!(writer, "{}", serde_json::to_string(&ack).unwrap()).is_err() {
                return;
            }
        }
    }

    /// Serves a relay's link until it leaves.
    fn join(
        self: &Arc<Self>,
        name: String,
        since: Instant,
        upgrade: Option<String>,
        writer: UnixStream,
        reader: BufReader<UnixStream>,
    ) {
        let link = Link::start("hub", writer);
        let machine = name.clone();
        {
            let mut laptops = self.laptops.lock().unwrap();
            laptops.push(Laptop {
                name,
                since,
                upgrade,
                link: Arc::clone(&link),
            });
            // Stable, so laptops that connected in the same instant keep
            // the order they joined in.
            laptops.sort_by_key(|laptop| laptop.since);
        }
        self.changed.notify_all();
        // The current item, so a machine that connects pastes what was last
        // copied, and its clock moves past that item's stamp before it makes
        // a copy of its own. On a thread, as the ack comes back through the
        // serving below; a copy that races it is the newer, and the laptop
        // keeps whichever is.
        if let Some(clip) = self.clipboard.lock().unwrap().clone() {
            let link = Arc::clone(&link);
            thread::spawn(move || link.request(Request::Clipboard { clip }));
        }
        #[cfg(target_os = "linux")]
        if let Some(mirror) = self.mirror.clone() {
            let (machine, link) = (machine.clone(), Arc::clone(&link));
            thread::spawn(move || mirror.joined(machine, link));
        }
        let (hub, from) = (Arc::clone(self), Arc::clone(&link));
        link.serve(reader, move |request| match request {
            Request::Ping => Ack::ok(),
            Request::Clipboard { clip } => hub.copied(Some(&from), clip),
            Request::Image { hash, data } => hub.keep(&hash, &data.0),
            Request::Fetch { hash } => hub.fetch(&hash),
            Request::Screenshot { image } => hub.screenshot(&machine, &image),
            Request::MirrorStatus => hub.mirror_status_for(&from),
            Request::MirrorWriting { writing } => hub.mirror_writing(&from, writing),
            request @ (Request::MirrorCompare { .. }
            | Request::MirrorPiece { .. }
            | Request::MirrorReturn { .. }
            | Request::MirrorFiles { .. }
            | Request::MirrorFolder { .. }) => hub.mirror_handback(&from, request),
            _ => Ack::error("the server does not take this request from the laptop"),
        });
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            mirror.left(&link);
        }
        self.laptops
            .lock()
            .unwrap()
            .retain(|laptop| !Arc::ptr_eq(&laptop.link, &link));
        self.changed.notify_all();
    }

    /// The laptop on `from`, or with `None` the server, copied `clip`.
    /// Unless an item at least as new is held, which is then on its way to
    /// that laptop already, it is kept and sent to every other laptop. Its
    /// image's bytes must be here first: the laptop is told when they are
    /// missing, and sends them and the clip again.
    fn copied(&self, from: Option<&Arc<Link>>, clip: Arc<Clip>) -> Ack {
        {
            let mut current = self.clipboard.lock().unwrap();
            if current
                .as_ref()
                .is_some_and(|held| held.key() >= clip.key())
            {
                return Ack::ok();
            }
            if let Some(image) = &clip.image {
                match &self.images {
                    Some(images) if images.has(&image.hash) => {}
                    Some(_) => {
                        return Ack {
                            missing: true,
                            ..Ack::ok()
                        };
                    }
                    None => return Ack::error("the server cannot keep images"),
                }
            }
            *current = Some(Arc::clone(&clip));
        }
        let others: Vec<Arc<Link>> = self
            .laptops
            .lock()
            .unwrap()
            .iter()
            .filter(|laptop| from.is_none_or(|from| !Arc::ptr_eq(&laptop.link, from)))
            .map(|laptop| Arc::clone(&laptop.link))
            .collect();
        // Each on a thread of its own, so a slow laptop holds up no other.
        for link in others {
            let clip = Arc::clone(&clip);
            thread::spawn(move || link.request(Request::Clipboard { clip }));
        }
        Ack::ok()
    }

    /// Keeps the bytes of an image a laptop copied.
    fn keep(&self, hash: &Hash, bytes: &[u8]) -> Ack {
        let Some(images) = &self.images else {
            return Ack::error("the server cannot keep images");
        };
        if bytes.len() > MAX_IMAGE {
            return Ack::error("the image is too large to share");
        }
        if images::hash(bytes) != *hash {
            return Ack::error("the image's bytes do not match its hash");
        }
        match images.put(hash, bytes) {
            Ok(()) => Ack::ok(),
            Err(err) => Ack::error(format!("the server could not keep the image: {err}")),
        }
    }

    /// Saves a screenshot taken on `machine` in `~/Screenshots`, once its
    /// bytes are here: the laptop is told when they are missing, and sends
    /// them and the screenshot again.
    fn screenshot(&self, machine: &str, image: &Image) -> Ack {
        let Some(images) = &self.images else {
            return Ack::error("the server cannot keep images");
        };
        let Some(bytes) = images.get(&image.hash) else {
            return Ack {
                missing: true,
                ..Ack::ok()
            };
        };
        let saved = screenshots::saved_in().map_err(|err| format!("{err:#}"));
        match saved.and_then(|dir| {
            screenshots::save(&dir, machine, &image.mime, &bytes, SystemTime::now())
        }) {
            Ok(_) => Ack::ok(),
            Err(reason) => Ack::error(format!(
                "the server could not save the screenshot: {reason}"
            )),
        }
    }

    /// The bytes of an image, for a laptop pasting it.
    fn fetch(&self, hash: &Hash) -> Ack {
        match self.images.as_ref().and_then(|images| images.get(hash)) {
            Some(bytes) => Ack {
                image: Some(Blob(bytes)),
                ..Ack::ok()
            },
            None => Ack::error("the image is no longer on the server"),
        }
    }

    /// Answers a clipboard stand-in, reading a copy's bytes from `reader`:
    /// the answer, and the bytes to send after it.
    fn board(&self, board: Board, reader: &mut impl Read) -> (Answer, Vec<u8>) {
        let result = match board {
            Board::Types => self.held().map(|clip| (types(&clip), Vec::new())),
            Board::Paste { mime } => self.held().and_then(|clip| self.paste(&clip, mime)),
            Board::Copy { mime, size } => self
                .copy_here(mime, size, reader)
                .map(|()| (Vec::new(), Vec::new())),
        };
        match result {
            Ok((types, bytes)) => (
                Answer {
                    error: None,
                    types,
                    size: bytes.len() as u64,
                },
                bytes,
            ),
            Err(reason) => (
                Answer {
                    error: Some(reason),
                    ..Answer::default()
                },
                Vec::new(),
            ),
        }
    }

    /// The item held, or why there is none to paste.
    fn held(&self) -> Result<Arc<Clip>, String> {
        if let Some(clip) = self.clipboard.lock().unwrap().clone() {
            return Ok(clip);
        }
        if self.laptops.lock().unwrap().is_empty() {
            Err("no machine is connected to tether".into())
        } else {
            Err("nothing is copied".into())
        }
    }

    /// `clip` as `mime`, or its text when `None`, else its image: the type
    /// it is pasted as, and its bytes.
    fn paste(&self, clip: &Clip, mime: Option<String>) -> Result<(Vec<String>, Vec<u8>), String> {
        let text = clip.text()?;
        let image = clip.image.as_ref();
        let wants_text = match &mime {
            Some(mime) => clipboard::is_text(mime),
            None => !text.is_empty() || image.is_none(),
        };
        if wants_text && !text.is_empty() {
            return Ok((vec![TEXT[0].to_owned()], text));
        }
        match image {
            // By a generic name too, `image`, as wl-paste takes one.
            Some(image)
                if mime.as_ref().is_none_or(|mime| {
                    *mime == image.mime || image.mime.split('/').next() == Some(mime)
                }) =>
            {
                self.images
                    .as_ref()
                    .and_then(|images| images.get(&image.hash))
                    .map(|bytes| (vec![image.mime.clone()], bytes))
                    .ok_or_else(|| "the image copied is no longer on the server".into())
            }
            _ => Err(format!(
                "the clipboard holds no {}",
                mime.as_deref().unwrap_or("text")
            )),
        }
    }

    /// A program on the server copied `size` bytes as `mime`, which follow
    /// on `reader`: they become the item held, and go to every laptop.
    fn copy_here(
        &self,
        mime: Option<String>,
        size: u64,
        reader: &mut impl Read,
    ) -> Result<(), String> {
        if self.laptops.lock().unwrap().is_empty() {
            return Err("no machine is connected to tether".into());
        }
        if size > MAX_MESSAGE as u64 {
            return Err(format!(
                "only copies up to {} MiB are shared",
                MAX_MESSAGE >> 20
            ));
        }
        let mut bytes = Vec::new();
        reader
            .take(size)
            .read_to_end(&mut bytes)
            .map_err(|err| format!("the copy did not arrive whole: {err}"))?;
        if bytes.len() as u64 != size {
            return Err("the copy did not arrive whole".into());
        }
        let image = match mime {
            Some(mime) if mime.starts_with("image/") => {
                if bytes.len() > MAX_IMAGE {
                    return Err(format!(
                        "images over {} MiB are not shared",
                        MAX_IMAGE >> 20
                    ));
                }
                let images = self
                    .images
                    .as_ref()
                    .ok_or("the server cannot keep images")?;
                let hash = images::hash(&bytes);
                images
                    .put(&hash, &bytes)
                    .map_err(|err| format!("the server could not keep the image: {err}"))?;
                Some(Image { hash, mime, size })
            }
            Some(mime) if !clipboard::is_text(&mime) => {
                return Err(format!("only text and images are shared, not {mime}"));
            }
            _ if std::str::from_utf8(&bytes).is_err() => {
                return Err("only text and images are shared, and this is neither".into());
            }
            _ => None,
        };
        let now_ms = clipboard::now_ms();
        let clip = {
            // The server's copy is the newest there is, though its clock be
            // behind a laptop's.
            let held = self.clipboard.lock().unwrap();
            let stamp = held
                .as_ref()
                .map_or(now_ms, |held| now_ms.max(held.stamp.saturating_add(1)));
            match image {
                Some(image) => Clip {
                    image: Some(image),
                    ..Clip::pack(&self.me, stamp, b"")
                },
                None => Clip::pack(&self.me, stamp, &bytes),
            }
        };
        match self.copied(None, Arc::new(clip)).error {
            Some(reason) => Err(reason),
            None => Ok(()),
        }
    }

    /// One ack per laptop the mirror was asked of, for `tether mirror
    /// status` on the server.
    fn mirror_status(&self) -> Vec<Ack> {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.status();
        }
        vec![Ack::error(MIRROR_OFF)]
    }

    /// Answers `tether bench`'s probe once a laptop holds it.
    fn mirror_probe(&self, path: &str, hash: &Hash) -> Ack {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.probe(path, hash);
        }
        let _ = (path, hash);
        Ack::error(MIRROR_OFF)
    }

    /// The mirror's ack for the laptop on `link`, for `tether mirror
    /// status` there.
    fn mirror_status_for(&self, link: &Arc<Link>) -> Ack {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.status_for(link);
        }
        let _ = link;
        Ack::error(MIRROR_OFF)
    }

    /// Records the trees the laptop on `link` took over since it joined.
    fn mirror_writing(&self, link: &Arc<Link>, writing: Vec<Writing>) -> Ack {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.taken_over(link, writing);
        }
        let _ = (link, writing);
        Ack::error(MIRROR_OFF)
    }

    /// Answers a request of a handback from the laptop on `link`.
    fn mirror_handback(&self, link: &Arc<Link>, request: Request) -> Ack {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.handback(link, request);
        }
        let _ = (link, request);
        Ack::error(MIRROR_OFF)
    }

    /// The trees the laptop on `link` took over.
    fn writing(&self, link: &Arc<Link>) -> Vec<Writing> {
        #[cfg(target_os = "linux")]
        if let Some(mirror) = &self.mirror {
            return mirror.writing_for(link);
        }
        let _ = link;
        Vec::new()
    }

    /// One ack per connected laptop, the newest first.
    fn status(&self) -> Vec<Ack> {
        self.laptops
            .lock()
            .unwrap()
            .iter()
            .rev()
            .map(|laptop| Ack {
                laptop: Some(laptop.name.clone()),
                connected_secs: Some(laptop.since.elapsed().as_secs()),
                upgrade: laptop.upgrade.clone(),
                writing: self.writing(&laptop.link),
                ..Ack::ok()
            })
            .collect()
    }

    /// Sends a request to the laptop that connected last, or `None` when no
    /// laptop is connected.
    fn forward(&self, request: Request) -> Option<Ack> {
        let link = Arc::clone(&self.laptops.lock().unwrap().last()?.link);
        let usage = request == Request::Usage;
        let sample = request == Request::Sample;
        let ack = answer(link.request(request), "the laptop");
        if sample && ack.error.is_none() {
            // Checked whole, as a screenshot's bytes are, and not passed on:
            // bench times it arriving here, and needs only to know it did.
            return Some(match ack.image {
                Some(Blob(bytes)) if bytes == bench::sample() => Ack::ok(),
                _ => Ack::error("the laptop's sample did not arrive whole"),
            });
        }
        if usage && ack.error.is_none() {
            // The server's share of the work is the hub's and the relay's.
            return Some(Ack {
                relay_cpu_us: ack
                    .relay_cpu_us
                    .zip(crate::bench::idle_cpu_us())
                    .map(|(relay, hub)| relay + hub),
                mirror_cpu_us: ack
                    .mirror_cpu_us
                    .map(|others| others + crate::bench::mirror_cpu_us()),
                ..ack
            });
        }
        Some(ack)
    }
}

/// The types the held item can be pasted as: every text type when it has
/// text, then its image's.
fn types(clip: &Clip) -> Vec<String> {
    let text: &[&str] = if clip.data.is_empty() { &[] } else { &TEXT };
    text.iter()
        .map(|mime| (*mime).to_owned())
        .chain(clip.image.as_ref().map(|image| image.mime.clone()))
        .collect()
}

/// The ack for a request sent to `peer`, such as "the laptop", or why it
/// got none.
pub fn answer(result: Result<Ack, Failed>, peer: &str) -> Ack {
    match result {
        Ok(ack) => ack,
        Err(Failed::NoAnswer) => Ack::error(format!("{peer} did not answer")),
        Err(Failed::Closed) => Ack::error(format!("{peer} is no longer connected")),
        Err(Failed::TooLarge) => Ack::error("the request is too large to send"),
    }
}

/// Joins the hub as a relay for `laptop`, starting the hub if none is
/// running, and returns the link to it and the stream to serve it from.
pub fn join(
    laptop: &str,
    connected: Duration,
    upgrade: Option<String>,
) -> Result<(Arc<Link>, UnixStream)> {
    let path = socket_path()?;
    let stream = match connect(&path)? {
        Some(stream) => stream,
        None => start(&path)?,
    };
    let join = Join::Join {
        laptop: laptop.to_owned(),
        connected_ms: connected.as_millis() as u64,
        upgrade,
    };
    writeln!(&stream, "{}", serde_json::to_string(&join)?)?;
    let link = Link::start("relay, to the hub", stream.try_clone()?);
    Ok((link, stream))
}

/// A connection to the hub, or `None` when none is listening.
pub fn connect(path: &Path) -> Result<Option<UnixStream>> {
    match UnixStream::connect(path) {
        Ok(stream) => Ok(Some(stream)),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(None)
        }
        Err(err) => Err(err).with_context(|| format!("could not reach {}", path.display())),
    }
}

/// Starts the hub through systemd's socket where there is a user systemd,
/// else as a process of its own, and connects to it.
fn start(path: &Path) -> Result<UnixStream> {
    let exe = std::env::current_exe()
        .and_then(|exe| exe.canonicalize())
        .context("could not find the tether binary")?;
    if !cfg!(target_os = "macos")
        && start_socket(&exe, path).is_ok()
        && let Some(stream) = wait_for(path)?
    {
        return Ok(stream);
    }
    let mut child = spawn::detached(Command::new(&exe).arg("hub"))
        // Not the relay's stdout, which is the link, nor its stderr, which
        // would keep the laptop's ssh session open for as long as the hub
        // runs.
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("could not start tether hub")?;
    // Reaped when it exits, so it is not left a zombie while the relay runs.
    thread::spawn(move || child.wait());
    match wait_for(path)? {
        Some(stream) => Ok(stream),
        None => bail!("tether hub did not start listening on {}", path.display()),
    }
}

fn wait_for(path: &Path) -> Result<Option<UnixStream>> {
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(stream) = connect(path)? {
            return Ok(Some(stream));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Writes the hub's socket and service units, where they differ from what is
/// there, and starts the socket.
fn start_socket(exe: &Path, path: &Path) -> Result<()> {
    let dir = service::systemd_user_dir()?;
    fs::create_dir_all(&dir).with_context(|| format!("could not create {}", dir.display()))?;
    let mut changed = false;
    for (name, contents) in [
        (SOCKET_UNIT, socket_unit(path)),
        (SERVICE_UNIT, service_unit(exe)),
    ] {
        let file = dir.join(name);
        if fs::read_to_string(&file).ok().as_deref() != Some(contents.as_str()) {
            fs::write(&file, contents)
                .with_context(|| format!("could not write {}", file.display()))?;
            changed = true;
        }
    }
    if changed {
        service::systemctl(&["daemon-reload"])?;
    }
    service::systemctl(&["start", SOCKET_UNIT])
}

fn socket_unit(path: &Path) -> String {
    format!(
        "# Written by tether relay, which starts it when a laptop connects.
[Unit]
Description=tether: the socket that starts the hub for connected laptops

[Socket]
ListenStream={}
SocketMode=0600
DirectoryMode=0700
RemoveOnStop=yes
",
        path.display()
    )
}

fn service_unit(exe: &Path) -> String {
    format!(
        "# Written by tether relay; started by {SOCKET_UNIT}.
[Unit]
Description=tether: serve every connected laptop
Requires={SOCKET_UNIT}

[Service]
ExecStart=\"{}\" hub
",
        exe.display()
    )
}
