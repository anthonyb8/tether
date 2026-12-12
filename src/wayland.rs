//! The clipboard of a Wayland desktop, through the data-control protocol,
//! which lets a client with no window, such as `tether connect`, see every
//! change to the clipboard and set it. KWin and wlroots compositors such as
//! sway offer it, as `ext-data-control-v1` or the older
//! `zwlr-data-control-unstable-v1`; the first is used when both are.
//!
//! One thread waits on the Wayland socket and wakes only when the compositor
//! has something to say, so nothing runs between copies. A copy is read on a
//! second thread, in the order copies were made, leaving the first free to
//! serve pastes of what tether itself put on the clipboard, including the
//! paste the second makes when it reads that back.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use wayland_client::globals::{GlobalListContents, registry_queue_init};
use wayland_client::protocol::{wl_registry, wl_seat};
use wayland_client::{Connection, Dispatch, Proxy, QueueHandle, event_created_child};
use wayland_protocols::ext::data_control::v1::client::{
    ext_data_control_device_v1 as ext_device, ext_data_control_manager_v1 as ext_manager,
    ext_data_control_offer_v1 as ext_offer, ext_data_control_source_v1 as ext_source,
};
use wayland_protocols_wlr::data_control::v1::client::{
    zwlr_data_control_device_v1 as wlr_device, zwlr_data_control_manager_v1 as wlr_manager,
    zwlr_data_control_offer_v1 as wlr_offer, zwlr_data_control_source_v1 as wlr_source,
};

use crate::clipboard::{self, Clipboard, Copy, Item, TEXT};
use crate::connect::Backoff;
use crate::images::MAX_IMAGE;

/// What KeePassXC, KWallet and other password managers offer alongside a
/// password, with the value `secret`.
const SECRET_HINT: &str = "x-kde-passwordManagerHint";
/// The image type read when a copy offers it, as screenshot tools do and
/// what a paste most often asks for; else the first `image/` type offered.
const PNG: &str = "image/png";
/// What tether offers alongside every item it puts on the clipboard, with
/// the item's [`clipboard::key`] in hex, so the watcher knows the item when
/// it, or a clipboard manager offering it again, comes back, without reading
/// an image whose bytes it would first have to fetch.
const MARKER: &str = "application/x-tether-item";
/// How long an application may go quiet while handing over what it offered
/// before the copy is given up on, so one that never finishes cannot stop
/// every later copy from being read.
const READ_TIMEOUT: Duration = Duration::from_secs(2);
/// The most text read from the clipboard: as much as one link message holds.
const MAX_READ: usize = 64 * 1024 * 1024;

/// Watches the desktop's clipboard for as long as `tether connect` runs.
/// Until there is a desktop it waits for its socket to appear, and it tries
/// again only once a connection that could share the clipboard is lost: a
/// desktop without data-control, such as GNOME, never gains it, so tether
/// stops there rather than ask again and again.
pub fn watch(clipboard: &Arc<Clipboard>) {
    let mut backoff = Backoff::default();
    loop {
        let started = Instant::now();
        let ended = session(clipboard);
        clipboard.watching(None);
        match ended {
            Ended::Unsupported(err) => {
                clipboard::write_status(&format!("off: {err:#}"));
                return;
            }
            Ended::NoDesktop(missing) => {
                clipboard::write_status(&format!(
                    "off: waiting for a Wayland desktop ({})",
                    missing.reason
                ));
                match missing.wait() {
                    Ok(()) => continue,
                    // Only when the runtime directory cannot be watched, as
                    // when it is gone: then trying again later is all there is.
                    Err(err) => clipboard::write_status(&format!(
                        "off: waiting for a Wayland desktop ({}), and could not watch for it: {err:#}",
                        missing.reason
                    )),
                }
            }
            Ended::Lost(err) => clipboard::write_status(&format!("off: {err:#}")),
        }
        if started.elapsed() >= Duration::from_secs(30) {
            backoff = Backoff::default();
        }
        thread::sleep(backoff.next_wait());
    }
}

/// Why a [`session`] ended, which decides what [`watch`] does next.
enum Ended {
    /// There is no desktop to talk to yet.
    NoDesktop(Missing),
    /// The desktop answered, but cannot share its clipboard.
    Unsupported(anyhow::Error),
    /// The connection to the desktop failed or ended.
    Lost(anyhow::Error),
}

/// One connection to the compositor, until it ends.
fn session(clipboard: &Arc<Clipboard>) -> Ended {
    let socket = match socket() {
        Ok(socket) => socket,
        Err(missing) => return Ended::NoDesktop(missing),
    };
    let lost = |err: anyhow::Error| Ended::Lost(err);
    let conn = match Connection::from_socket(socket).context("could not talk to the desktop") {
        Ok(conn) => conn,
        Err(err) => return lost(err),
    };
    let (globals, mut queue) = match registry_queue_init::<Watcher>(&conn)
        .context("could not list what the desktop offers")
    {
        Ok(init) => init,
        Err(err) => return lost(err),
    };
    let qh = queue.handle();
    let seat: wl_seat::WlSeat = match globals.bind(&qh, 1..=1, ()) {
        Ok(seat) => seat,
        Err(err) => return lost(anyhow::Error::new(err).context("the desktop has no seat")),
    };
    let (board, protocol) = if let Ok(manager) =
        globals.bind::<ext_manager::ExtDataControlManagerV1, _, _>(&qh, 1..=1, ())
    {
        let device = manager.get_data_device(&seat, &qh, ());
        (Board::Ext(manager, device), "ext-data-control-v1")
    } else if let Ok(manager) =
        globals.bind::<wlr_manager::ZwlrDataControlManagerV1, _, _>(&qh, 1..=1, ())
    {
        // Version 1 sends no primary selection, which tether leaves alone.
        let device = manager.get_data_device(&seat, &qh, ());
        (Board::Wlr(manager, device), "wlr-data-control-unstable-v1")
    } else {
        return Ended::Unsupported(anyhow!(
            "the desktop does not offer the data-control protocol, as KDE Plasma and sway do"
        ));
    };

    let (reads, to_read) = mpsc::channel();
    {
        let conn = conn.clone();
        let clipboard = Arc::clone(clipboard);
        thread::spawn(move || read_copies(&conn, &clipboard, &to_read));
    }
    let board = Arc::new(board);
    {
        let (conn, qh, board) = (conn.clone(), qh.clone(), Arc::clone(&board));
        clipboard.watching(Some(Box::new(move |item| {
            board.set(&qh, item);
            conn.flush()
                .map_err(|err| format!("could not set the clipboard: {err}"))
        })));
    }
    clipboard::write_status(&format!("shared through {protocol}"));

    let mut watcher = Watcher {
        reads,
        clipboard: Arc::clone(clipboard),
        first: true,
        finished: false,
    };
    while !watcher.finished {
        if let Err(err) = queue.blocking_dispatch(&mut watcher) {
            return lost(anyhow::Error::new(err).context("lost the desktop's clipboard"));
        }
    }
    lost(anyhow!("the desktop's clipboard went away"))
}

/// The compositor's socket: `WAYLAND_DISPLAY`, a name in the runtime
/// directory or a path. A background `tether connect` started at login
/// may have started before the desktop shared it, so it looks in the
/// desktop's environment for systemd too, and failing that takes the
/// desktop's socket in the runtime directory, once there is one.
fn socket() -> Result<UnixStream, Missing> {
    let runtime = crate::config::runtime_dir().map_err(|err| Missing {
        dir: None,
        name: None,
        reason: format!("{err:#}"),
    })?;
    let display = std::env::var("WAYLAND_DISPLAY")
        .ok()
        .filter(|d| !d.is_empty())
        .or_else(|| {
            crate::state::in_background()
                .then(|| crate::service::systemd_env("WAYLAND_DISPLAY"))
                .flatten()
        });
    let path = match display {
        Some(display) => runtime.join(display),
        None => desktop_in(&runtime).ok_or_else(|| Missing {
            reason: "WAYLAND_DISPLAY is not set".into(),
            dir: Some(runtime),
            name: None,
        })?,
    };
    UnixStream::connect(&path).map_err(|err| Missing {
        reason: format!("could not reach {}: {err}", path.display()),
        dir: path.parent().map(Path::to_path_buf),
        name: path.file_name().map(OsStr::to_os_string),
    })
}

/// A compositor's socket in `runtime`: `wayland-0` before `wayland-1`, as
/// libwayland numbers them from 0.
fn desktop_in(runtime: &Path) -> Option<PathBuf> {
    let mut sockets: Vec<PathBuf> = std::fs::read_dir(runtime)
        .ok()?
        .flatten()
        .filter(|entry| is_desktop(&entry.file_name()))
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_socket()))
        .map(|entry| entry.path())
        .collect();
    sockets.sort();
    sockets.into_iter().next()
}

/// Whether `name` is a compositor's socket rather than its lock file.
fn is_desktop(name: &OsStr) -> bool {
    let name = name.as_bytes();
    name.starts_with(b"wayland-") && !name.ends_with(b".lock")
}

/// Where the compositor's socket is not yet, and why that matters.
struct Missing {
    /// The directory it appears in, `None` when there is none to watch.
    dir: Option<PathBuf>,
    /// Its name, `None` for any compositor's socket.
    name: Option<OsString>,
    reason: String,
}

impl Missing {
    /// Blocks until something is created in the directory that may be the
    /// socket, waking on nothing else, so a `tether connect` started before
    /// the desktop costs nothing while it waits. It may return early, as for
    /// a socket's name reused by the next desktop; the caller tries again.
    fn wait(&self) -> Result<()> {
        let dir = self.dir.as_ref().with_context(|| self.reason.clone())?;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
        // SAFETY: inotify_init1 takes only flags; a descriptor it returns is
        // owned here alone.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error()).context("could not start inotify");
        }
        // SAFETY: fd was just opened and is owned by nothing else.
        let mut inotify = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
        // SAFETY: path is NUL-terminated and outlives the call.
        let watch = unsafe {
            libc::inotify_add_watch(
                inotify.as_raw_fd(),
                path.as_ptr(),
                libc::IN_CREATE | libc::IN_MOVED_TO,
            )
        };
        if watch < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("could not watch {}", dir.display()));
        }
        // It may have appeared between the try and the watch.
        if socket().is_ok() {
            return Ok(());
        }
        let mut buf = [0u8; 4096];
        loop {
            let len = inotify.read(&mut buf).context("could not read inotify")?;
            let mut at = 0;
            while at + INOTIFY_HEAD <= len {
                // SAFETY: the kernel writes whole events, each a header
                // followed by `len` bytes of NUL-padded name; the read is
                // unaligned, as the buffer has no alignment of its own.
                let event: libc::inotify_event =
                    unsafe { std::ptr::read_unaligned(buf[at..].as_ptr().cast()) };
                let name = &buf[at + INOTIFY_HEAD..at + INOTIFY_HEAD + event.len as usize];
                let name = OsStr::from_bytes(name.split(|&b| b == 0).next().unwrap_or_default());
                at += INOTIFY_HEAD + event.len as usize;
                let wanted = match &self.name {
                    Some(wanted) => name == wanted,
                    None => is_desktop(name),
                };
                if wanted {
                    return Ok(());
                }
            }
        }
    }
}

/// The size of an inotify event before its name.
const INOTIFY_HEAD: usize = std::mem::size_of::<libc::inotify_event>();

/// What the event thread hands the reading thread.
struct Watcher {
    reads: Sender<Offer>,
    /// To fetch the bytes of an image tether put on the clipboard, when
    /// something pastes it.
    clipboard: Arc<Clipboard>,
    /// Whether the next selection is the one the compositor announces on
    /// connecting, which was copied before tether was watching, so is not a
    /// copy to send.
    first: bool,
    /// The compositor ended the data device, as when the seat went away.
    finished: bool,
}

impl Watcher {
    fn selection(&mut self, offer: Option<Offer>) {
        // The first is announced even when the clipboard is empty.
        let first = std::mem::take(&mut self.first);
        let Some(offer) = offer else { return };
        if first {
            offer.destroy();
            return;
        }
        let _ = self.reads.send(offer);
    }
}

/// Reads each copy in turn and passes it on.
fn read_copies(conn: &Connection, clipboard: &Clipboard, offers: &Receiver<Offer>) {
    for offer in offers {
        let copy = read_copy(conn, clipboard, &offer);
        offer.destroy();
        let _ = conn.flush();
        if let Some(copy) = copy {
            clipboard.copied(copy);
        }
    }
}

/// What was copied, or `None` when it is nothing tether shares or the item
/// tether itself put there.
fn read_copy(conn: &Connection, clipboard: &Clipboard, offer: &Offer) -> Option<Copy> {
    let mimes = offer.mimes();
    let offers = |wanted: &str| mimes.iter().any(|mime| mime == wanted);
    // Offering the hint at all marks a secret: `secret` is its only value in
    // use, and not reading it means no slow, empty or odd hint can let a
    // password out. A secret is never read at all.
    if offers(SECRET_HINT) {
        return Some(Copy {
            secret: true,
            ..Copy::default()
        });
    }
    if offers(MARKER)
        && let Ok(key) = read(conn, offer, MARKER, 64)
        && let Some(key) = std::str::from_utf8(&key)
            .ok()
            .and_then(|key| u64::from_str_radix(key, 16).ok())
        && clipboard.holds(key)
    {
        return None;
    }
    let mut copy = Copy::default();
    if let Some(text) = TEXT.iter().find(|text| offers(text))
        && let Ok(text) = read(conn, offer, text, MAX_READ)
        && std::str::from_utf8(&text).is_ok()
    {
        copy.text = text;
    }
    let image = if offers(PNG) {
        Some(PNG)
    } else {
        mimes
            .iter()
            .map(String::as_str)
            .find(|mime| mime.starts_with("image/"))
    };
    if let Some(mime) = image {
        match read(conn, offer, mime, MAX_IMAGE) {
            Ok(bytes) if !bytes.is_empty() => copy.image = Some((mime.to_owned(), bytes)),
            Err(Unread::TooLarge) => copy.too_large = true,
            _ => {}
        }
    }
    // Not text or an image, such as files, which tether does not share.
    (!copy.text.is_empty() || copy.image.is_some() || copy.too_large).then_some(copy)
}

/// Why nothing was read.
enum Unread {
    /// Over the most asked for.
    TooLarge,
    /// The application gave nothing, or took too long.
    Failed,
}

/// What the application behind `offer` gives for `mime`, up to `max` bytes.
fn read(conn: &Connection, offer: &Offer, mime: &str, max: usize) -> Result<Vec<u8>, Unread> {
    let (mut file, writing) = std::io::pipe().map_err(|_| Unread::Failed)?;
    offer.receive(mime, writing.as_fd());
    conn.flush().map_err(|_| Unread::Failed)?;
    // The application holds its own copy of the write end now; once it
    // closes it, the read below ends.
    drop(writing);
    let mut bytes = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let mut poll = libc::pollfd {
            fd: file.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll reads and writes only the one pollfd it is given.
        let ready = unsafe { libc::poll(&mut poll, 1, READ_TIMEOUT.as_millis() as libc::c_int) };
        if ready <= 0 {
            return Err(Unread::Failed);
        }
        match file.read(&mut buf) {
            Ok(0) => return Ok(bytes),
            Ok(n) if bytes.len() + n <= max => bytes.extend_from_slice(&buf[..n]),
            Ok(_) => return Err(Unread::TooLarge),
            Err(_) => return Err(Unread::Failed),
        }
    }
}

/// Hands `item` as `mime` to an application pasting it, on a thread of its
/// own, so a slow one, or an image's fetch, holds up nothing.
fn serve(clipboard: &Arc<Clipboard>, item: &Arc<Item>, mime: &str, fd: OwnedFd) {
    let (clipboard, item, mime) = (Arc::clone(clipboard), Arc::clone(item), mime.to_owned());
    thread::spawn(move || {
        let bytes = match &item.image {
            _ if mime == MARKER => format!("{:x}", item.key).into_bytes(),
            Some(image) if image.mime == mime => match clipboard.image(image) {
                Ok(bytes) => bytes,
                Err(reason) => {
                    // Closing the pipe tells the application there is
                    // nothing to paste.
                    eprintln!("tether: could not paste the image: {reason}");
                    return;
                }
            },
            _ => item.text.clone(),
        };
        // A paste the application gave up on is not tether's to report.
        let _ = File::from(fd).write_all(&bytes);
    });
}

/// The data-control objects tether holds, in whichever protocol the
/// compositor offers.
enum Board {
    Ext(
        ext_manager::ExtDataControlManagerV1,
        ext_device::ExtDataControlDeviceV1,
    ),
    Wlr(
        wlr_manager::ZwlrDataControlManagerV1,
        wlr_device::ZwlrDataControlDeviceV1,
    ),
}

impl Board {
    /// Puts `item` on the clipboard, its text offered as every text type
    /// and its image as the type it was copied as, and serves it until
    /// something else is copied.
    fn set(&self, qh: &QueueHandle<Watcher>, item: Arc<Item>) {
        let text: &[&str] = if item.text.is_empty() { &[] } else { &TEXT };
        let mimes: Vec<String> = text
            .iter()
            .map(|mime| (*mime).to_owned())
            .chain(item.image.as_ref().map(|image| image.mime.clone()))
            .chain([MARKER.to_owned()])
            .collect();
        match self {
            Board::Ext(manager, device) => {
                let source = manager.create_data_source(qh, Arc::clone(&item));
                for mime in &mimes {
                    source.offer(mime.clone());
                }
                device.set_selection(Some(&source));
            }
            Board::Wlr(manager, device) => {
                let source = manager.create_data_source(qh, Arc::clone(&item));
                for mime in &mimes {
                    source.offer(mime.clone());
                }
                device.set_selection(Some(&source));
            }
        }
    }
}

/// A copy on the clipboard, which tether may read in any of the types the
/// application offers.
enum Offer {
    Ext(ext_offer::ExtDataControlOfferV1),
    Wlr(wlr_offer::ZwlrDataControlOfferV1),
}

/// The types an offer comes in, gathered as the compositor lists them.
type Mimes = Mutex<Vec<String>>;

impl Offer {
    fn mimes(&self) -> Vec<String> {
        let mimes = match self {
            Offer::Ext(offer) => offer.data::<Mimes>(),
            Offer::Wlr(offer) => offer.data::<Mimes>(),
        };
        mimes.map(|m| m.lock().unwrap().clone()).unwrap_or_default()
    }

    fn receive(&self, mime: &str, fd: std::os::fd::BorrowedFd<'_>) {
        match self {
            Offer::Ext(offer) => offer.receive(mime.into(), fd),
            Offer::Wlr(offer) => offer.receive(mime.into(), fd),
        }
    }

    fn destroy(&self) {
        match self {
            Offer::Ext(offer) => offer.destroy(),
            Offer::Wlr(offer) => offer.destroy(),
        }
    }
}

impl Dispatch<wl_registry::WlRegistry, GlobalListContents> for Watcher {
    fn event(
        _: &mut Self,
        _: &wl_registry::WlRegistry,
        _: wl_registry::Event,
        _: &GlobalListContents,
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}

impl Dispatch<wl_seat::WlSeat, ()> for Watcher {
    fn event(
        _: &mut Self,
        _: &wl_seat::WlSeat,
        _: wl_seat::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}

/// The two protocols are the same but for their names, so one set of event
/// handlers serves both.
macro_rules! data_control {
    ($variant:ident, $manager:ident::$Manager:ident, $device:ident::$Device:ident, $offer:ident::$Offer:ident, $source:ident::$Source:ident) => {
        impl Dispatch<$manager::$Manager, ()> for Watcher {
            fn event(
                _: &mut Self,
                _: &$manager::$Manager,
                _: $manager::Event,
                _: &(),
                _: &Connection,
                _: &QueueHandle<Self>,
            ) {
            }
        }

        impl Dispatch<$device::$Device, ()> for Watcher {
            fn event(
                watcher: &mut Self,
                _: &$device::$Device,
                event: $device::Event,
                _: &(),
                _: &Connection,
                _: &QueueHandle<Self>,
            ) {
                match event {
                    $device::Event::Selection { id } => watcher.selection(id.map(Offer::$variant)),
                    // The selected text tether leaves alone; each comes in an
                    // offer of its own.
                    $device::Event::PrimarySelection { id: Some(offer) } => offer.destroy(),
                    $device::Event::Finished => watcher.finished = true,
                    _ => {}
                }
            }

            event_created_child!(Watcher, $device::$Device, [
                $device::EVT_DATA_OFFER_OPCODE => ($offer::$Offer, Mimes::default()),
            ]);
        }

        impl Dispatch<$offer::$Offer, Mimes> for Watcher {
            fn event(
                _: &mut Self,
                _: &$offer::$Offer,
                event: $offer::Event,
                mimes: &Mimes,
                _: &Connection,
                _: &QueueHandle<Self>,
            ) {
                if let $offer::Event::Offer { mime_type } = event {
                    mimes.lock().unwrap().push(mime_type);
                }
            }
        }

        impl Dispatch<$source::$Source, Arc<Item>> for Watcher {
            fn event(
                watcher: &mut Self,
                source: &$source::$Source,
                event: $source::Event,
                item: &Arc<Item>,
                _: &Connection,
                _: &QueueHandle<Self>,
            ) {
                match event {
                    $source::Event::Send { mime_type, fd } => {
                        serve(&watcher.clipboard, item, &mime_type, fd)
                    }
                    // Something else was copied; this text is no longer offered.
                    $source::Event::Cancelled => source.destroy(),
                    _ => {}
                }
            }
        }
    };
}

data_control!(
    Ext,
    ext_manager::ExtDataControlManagerV1,
    ext_device::ExtDataControlDeviceV1,
    ext_offer::ExtDataControlOfferV1,
    ext_source::ExtDataControlSourceV1
);
data_control!(
    Wlr,
    wlr_manager::ZwlrDataControlManagerV1,
    wlr_device::ZwlrDataControlDeviceV1,
    wlr_offer::ZwlrDataControlOfferV1,
    wlr_source::ZwlrDataControlSourceV1
);
