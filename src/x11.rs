//! The X11 clipboard, through XWayland, for a desktop whose own clipboard
//! cannot be watched: GNOME's compositor offers no data-control, but keeps
//! the X11 CLIPBOARD selection in step with its Wayland clipboard both ways
//! while XWayland runs. tether stays connected to XWayland as long as it
//! watches, which keeps an XWayland that GNOME starts on demand running.
//!
//! Two connections, each with a window of its own: one is told of each
//! change of the clipboard's owner through XFixes and reads the copy, the
//! other owns the clipboard while it holds an item from elsewhere and hands
//! it to each application pasting it. Each thread sleeps on its socket until
//! the X server has something to say, so nothing runs between copies; apart,
//! a slow copy never holds up a paste, and the watcher knows tether's own
//! item by the window that owns it.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::Context;
use x11rb::connection::Connection;
use x11rb::errors::{ConnectionError, ReplyError, ReplyOrIdError};
use x11rb::protocol::Event;
use x11rb::protocol::xfixes::{ConnectionExt as _, SelectionEventMask};
use x11rb::protocol::xproto::{
    Atom, AtomEnum, ChangeWindowAttributesAux, ConnectionExt as _, CreateWindowAux, EventMask,
    PropMode, Property, SELECTION_NOTIFY_EVENT, SelectionNotifyEvent, SelectionRequestEvent,
    Window, WindowClass,
};
use x11rb::rust_connection::{DefaultStream, RustConnection};
use x11rb::wrapper::ConnectionExt as _;
use x11rb::{COPY_DEPTH_FROM_PARENT, COPY_FROM_PARENT, CURRENT_TIME, NONE};

use crate::clipboard::{self, Clipboard, Copy, Item, Unread};
use crate::connect::Backoff;
use crate::inotify;

/// How long an application may go quiet while handing over what it offered
/// before the copy is given up on, as on Wayland.
const READ_TIMEOUT: Duration = Duration::from_secs(2);
/// The most handed over in one piece. A larger paste goes by INCR, piece by
/// piece, as X11 asks for anything over what one request may carry. A plain
/// request carries at most 256 KiB, header and all, so a piece this size
/// fits only because x11rb uses BIG-REQUESTS, which every X server tether
/// meets, XWayland and Xvfb among them, offers, raising that to 16 MiB or
/// more.
const PIECE: usize = 256 * 1024;
/// How long a paste going by INCR may wait for the pasting application to
/// take its next piece before tether gives up on it. An application takes
/// each piece as soon as it comes; one that has stopped, yet keeps its
/// window, would otherwise keep the whole paste, up to 64 MiB, in memory,
/// and wake tether on every change of its window's properties, such as its
/// title, until the window went.
const SEND_IDLE: Duration = Duration::from_secs(10);
/// The most pastes going by INCR at once. One more gives up on the one that
/// has waited longest, so many abandoned at once hold no more than this
/// many items' bytes even before [`SEND_IDLE`] has passed.
const MAX_SENDING: usize = 8;
/// The most read of the types a copy is offered in.
const MAX_TARGETS: usize = 64 * 1024;
/// Where X11 servers listen on this machine, XWayland among them.
const SOCKETS: &str = "/tmp/.X11-unix";
/// How long a socket that refuses is given to start listening before it
/// counts as one a server left behind.
const LISTENING: Duration = Duration::from_secs(2);
/// What a cookie in an Xauthority file is for.
const COOKIE: &[u8] = b"MIT-MAGIC-COOKIE-1";

x11rb::atom_manager! {
    Atoms: AtomsCookie {
        CLIPBOARD,
        TARGETS,
        INCR,
        // Where the watcher has a copy handed over, on its own window.
        TETHER_COPY: b"_TETHER_COPY",
    }
}

/// Watches the X11 clipboard for as long as `tether connect` runs, once the
/// desktop's own could not be watched, for the reason `unsupported`. Until
/// XWayland is up it waits for its socket to appear, and it connects again
/// whenever the connection is lost.
pub fn watch(clipboard: &Arc<Clipboard>, unsupported: &str) {
    let mut backoff = Backoff::default();
    loop {
        let started = Instant::now();
        let ended = session(clipboard);
        clipboard.watching(None);
        match ended {
            Ended::NoDisplay(why) => {
                clipboard::write_status(&format!("off: {unsupported}, and {why}"));
                return;
            }
            Ended::Missing(socket) => {
                let waiting = format!("off: waiting for XWayland at {}", socket.display());
                clipboard::write_status(&waiting);
                match wait(&socket) {
                    Ok(()) => continue,
                    // Only when the directories cannot be watched, as when
                    // inotify is out of watches: then trying again later is
                    // all there is.
                    Err(err) => clipboard::write_status(&format!(
                        "{waiting}, and could not watch for it: {err:#}"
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
    /// There is no X11 display to share the clipboard through, nor will
    /// there be.
    NoDisplay(String),
    /// The display's socket is not there yet.
    Missing(PathBuf),
    /// The connection to the X server failed or ended.
    Lost(anyhow::Error),
}

/// Two connections to the X server, until either ends.
fn session(clipboard: &Arc<Clipboard>) -> Ended {
    let display = match Display::from_env() {
        Ok(display) => display,
        Err(why) => return Ended::NoDisplay(why),
    };
    let lost = |err: anyhow::Error| Ended::Lost(err);
    let watching = match display.connect() {
        Ok(conn) => conn,
        Err(ended) => return ended,
    };
    let owning = match display.connect() {
        Ok(conn) => conn,
        Err(ended) => return ended,
    };
    let mut watcher = match Watcher::new(watching, display.screen) {
        Ok(watcher) => watcher,
        Err(err) => return lost(err),
    };
    let owner = match Owner::new(owning, display.screen, Arc::clone(clipboard)) {
        Ok(owner) => Arc::new(owner),
        Err(err) => return lost(err),
    };
    {
        let (owner, watching) = (Arc::clone(&owner), Arc::clone(&watcher.conn));
        thread::spawn(move || {
            owner.serve();
            // So the watcher ends the session too, and it starts over.
            hang_up(&watching);
        });
    }
    {
        let owner = Arc::clone(&owner);
        clipboard.watching(Some(Box::new(move |item| owner.set(item))));
    }
    clipboard::write_status("shared through the X11 clipboard (XWayland)");

    let err = watcher.watch(clipboard, owner.window);
    hang_up(&owner.conn);
    lost(anyhow::Error::new(err).context("lost the X11 clipboard"))
}

/// Ends a connection, waking whichever thread waits on it.
fn hang_up(conn: &RustConnection) {
    // SAFETY: shutdown only changes the state of a socket the connection
    // still holds open.
    unsafe { libc::shutdown(conn.stream().as_raw_fd(), libc::SHUT_RDWR) };
}

/// The X server `DISPLAY` names, which must be one on this machine, as
/// XWayland is.
struct Display {
    socket: PathBuf,
    number: u16,
    screen: usize,
}

impl Display {
    /// From `DISPLAY`, or, for a background `tether connect` started before
    /// the desktop shared it, the desktop's environment for systemd.
    fn from_env() -> Result<Display, String> {
        let name = std::env::var("DISPLAY")
            .ok()
            .filter(|d| !d.is_empty())
            .or_else(|| {
                crate::state::in_background()
                    .then(|| crate::service::systemd_env("DISPLAY"))
                    .flatten()
            })
            .ok_or("DISPLAY is not set, so there is no XWayland to share it through")?;
        Display::parse(&name)
    }

    /// The display `name` names, as Xlib reads `DISPLAY`: `[protocol/][host]:number[.screen]`,
    /// where only no host or `unix`, by no protocol or `unix`, is a socket
    /// on this machine. Anything else, a host's name or `localhost` among
    /// them, goes by TCP, as an X server reached through ssh does, which
    /// XWayland never is.
    fn parse(name: &str) -> Result<Display, String> {
        let malformed = || format!("DISPLAY {name:?} is not a display");
        let (protocol, rest) = match name.rsplit_once('/') {
            Some((protocol, rest)) => (Some(protocol), rest),
            None => (None, name),
        };
        let (host, rest) = rest.rsplit_once(':').ok_or_else(malformed)?;
        let (number, screen) = rest.split_once('.').unwrap_or((rest, "0"));
        let number: u16 = number.parse().map_err(|_| malformed())?;
        let screen: usize = screen.parse().map_err(|_| malformed())?;
        let local = matches!(host, "" | "unix") && protocol.is_none_or(|p| p == "unix");
        if !local {
            return Err(format!(
                "DISPLAY {name:?} is not on this machine, as XWayland would be"
            ));
        }
        Ok(Display {
            socket: Path::new(SOCKETS).join(format!("X{number}")),
            number,
            screen,
        })
    }

    fn connect(&self) -> Result<Arc<RustConnection>, Ended> {
        let stream = UnixStream::connect(&self.socket).map_err(|err| match err.kind() {
            // Not up yet, or a socket its last run left.
            ErrorKind::NotFound | ErrorKind::ConnectionRefused => {
                Ended::Missing(self.socket.clone())
            }
            _ => Ended::Lost(
                anyhow::Error::new(err)
                    .context(format!("could not reach {}", self.socket.display())),
            ),
        })?;
        let lost = |err: anyhow::Error| Ended::Lost(err);
        let (stream, _) = DefaultStream::from_unix_stream(stream)
            .context("could not use the X11 socket")
            .map_err(lost)?;
        let (name, data) = xauthority()
            .and_then(|file| cookie(&file, self.number))
            .unwrap_or_default();
        let conn =
            RustConnection::connect_to_stream_with_auth_info(stream, self.screen, name, data)
                .context("XWayland would not let tether connect")
                .map_err(lost)?;
        Ok(Arc::new(conn))
    }
}

/// Waits for `socket` to appear and take connections, waking on nothing else
/// once one left by a server since gone has refused for [`LISTENING`]. Before
/// the first X server since boot even its directory may not be there, so that
/// is waited for first, in the directory above, for it cannot be watched
/// before.
fn wait(socket: &Path) -> anyhow::Result<()> {
    let dir = socket.parent().context("the socket has no directory")?;
    let name = socket.file_name().context("the socket has no name")?;
    if !dir.is_dir() {
        let above = dir.parent().context("the socket's directory has none")?;
        let dir_name = dir
            .file_name()
            .context("the socket's directory has no name")?;
        inotify::wait_for(above, |created| created == dir_name, || dir.is_dir())?;
    }
    inotify::wait_for(
        dir,
        |created| created == name,
        // A server binds its socket, which is all inotify sees, and only then
        // listens on it, so one found refusing may be a moment from taking
        // connections, with nothing more to wake on when it does. One still
        // refusing after that was left by a server since gone, and the next
        // one makes it anew. This runs once the directory is watched, so a
        // socket made meanwhile still wakes the wait.
        || {
            let until = Instant::now() + LISTENING;
            while socket.exists() {
                if UnixStream::connect(socket).is_ok() {
                    return true;
                }
                if Instant::now() >= until {
                    return false;
                }
                thread::sleep(Duration::from_millis(20));
            }
            false
        },
    )
}

/// The Xauthority file the desktop names, which holds the cookie XWayland
/// asks for. A background connect's own `XAUTHORITY` may name the file of a
/// login since ended, gone now, so the desktop's for systemd is next.
fn xauthority() -> Option<PathBuf> {
    let own = std::env::var_os("XAUTHORITY")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    let desktops = || {
        crate::state::in_background()
            .then(|| crate::service::systemd_env("XAUTHORITY"))
            .flatten()
            .map(PathBuf::from)
    };
    let home = || std::env::var_os("HOME").map(|home| Path::new(&home).join(".Xauthority"));
    [own, desktops(), home()]
        .into_iter()
        .flatten()
        .find(|path| path.exists())
}

/// The cookie for display `number` in the Xauthority file at `path`, as an
/// authorization's name and data.
fn cookie(path: &Path, number: u16) -> Option<(Vec<u8>, Vec<u8>)> {
    find_cookie(&std::fs::read(path).ok()?, number, &hostname())
}

/// This machine's name, which an Xauthority entry for a local display is
/// written for.
fn hostname() -> Vec<u8> {
    let mut name = [0u8; 256];
    // SAFETY: gethostname writes at most the length it is given into the
    // buffer it is given.
    if unsafe { libc::gethostname(name.as_mut_ptr().cast(), name.len()) } != 0 {
        return Vec::new();
    }
    let len = name.iter().position(|&b| b == 0).unwrap_or(name.len());
    name[..len].to_vec()
}

/// The cookie for display `number` in `file`, whose entries are a family,
/// then an address, a display number, a name and data, each a big-endian
/// length and that many bytes, on the machine named `host`.
///
/// A file can hold several that fit, as one a login wrote for this machine
/// beside one for anywhere, so they are ranked as libXau ranks them: an
/// entry for this machine by its name, then one for anywhere, then, as the
/// machine's name may have changed since the entry was written, one for
/// this machine by any name. A file cut short keeps what came before the
/// cut, as libXau stops reading there.
fn find_cookie(mut file: &[u8], number: u16, host: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    /// A connection on this machine, and one from anywhere.
    const LOCAL: u16 = 256;
    const WILD: u16 = 65535;
    fn take<'a>(file: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = file.split_at_checked(len)?;
        *file = rest;
        Some(taken)
    }
    fn u16_at(file: &mut &[u8]) -> Option<u16> {
        take(file, 2).map(|bytes| u16::from_be_bytes([bytes[0], bytes[1]]))
    }
    fn field<'a>(file: &mut &'a [u8]) -> Option<&'a [u8]> {
        let len = u16_at(file)?;
        take(file, len.into())
    }
    fn entry<'a>(file: &mut &'a [u8]) -> Option<(u16, [&'a [u8]; 4])> {
        Some((
            u16_at(file)?,
            [field(file)?, field(file)?, field(file)?, field(file)?],
        ))
    }
    let number = number.to_string();
    // The best yet, by its rank, lower first.
    let mut best: Option<(u8, &[u8])> = None;
    while let Some((family, [address, entry_number, name, data])) = entry(&mut file) {
        if (!entry_number.is_empty() && entry_number != number.as_bytes()) || name != COOKIE {
            continue;
        }
        let rank = match family {
            LOCAL if address == host => 0,
            WILD => 1,
            LOCAL => 2,
            _ => continue,
        };
        if best.is_none_or(|(best, _)| rank < best) {
            best = Some((rank, data));
        }
    }
    best.map(|(_, data)| (COOKIE.to_vec(), data.to_vec()))
}

/// A window of tether's own on `conn`'s screen, to own the clipboard or to
/// have copies handed over to, which no one sees.
fn window(
    conn: &RustConnection,
    screen: usize,
    events: EventMask,
) -> Result<Window, ReplyOrIdError> {
    let root = conn.setup().roots[screen].root;
    let window = conn.generate_id()?;
    conn.create_window(
        COPY_DEPTH_FROM_PARENT,
        window,
        root,
        0,
        0,
        1,
        1,
        0,
        WindowClass::INPUT_ONLY,
        COPY_FROM_PARENT,
        &CreateWindowAux::new().event_mask(events),
    )?;
    Ok(window)
}

/// The connection told of each copy, which reads it.
struct Watcher {
    conn: Arc<RustConnection>,
    screen: usize,
    /// Where copies are handed over, and told of; a new one after each read
    /// given up on, see [`Watcher::give_up`].
    window: Window,
    atoms: Atoms,
    /// The owner of the newest copy not read yet, `None` while there is none.
    copied: Option<Window>,
}

impl Watcher {
    fn new(conn: Arc<RustConnection>, screen: usize) -> anyhow::Result<Watcher> {
        let atoms = Atoms::new(conn.as_ref())?.reply()?;
        conn.xfixes_query_version(5, 0)?
            .reply()
            .context("the X server cannot say when something is copied (no XFixes)")?;
        let window = Watcher::listen(&conn, screen, &atoms)?;
        conn.flush()?;
        Ok(Watcher {
            conn,
            screen,
            window,
            atoms,
            copied: None,
        })
    }

    /// A window told of each copy, and of changes to its properties, to
    /// read a copy handed over in pieces.
    fn listen(
        conn: &RustConnection,
        screen: usize,
        atoms: &Atoms,
    ) -> Result<Window, ReplyOrIdError> {
        let window = window(conn, screen, EventMask::PROPERTY_CHANGE)?;
        conn.xfixes_select_selection_input(
            window,
            atoms.CLIPBOARD,
            SelectionEventMask::SET_SELECTION_OWNER,
        )?;
        Ok(window)
    }

    /// Gives up on a read the application may still be handing over, as
    /// one too slow or too large, and returns `why`. Left on this window,
    /// its late answer or its next piece would land in the next read, so
    /// copies are handed over to a new window from now on, and the old one
    /// is destroyed, which ends any writing to it with an error.
    fn give_up(&mut self, why: Unread) -> Unread {
        let renewed = Watcher::listen(&self.conn, self.screen, &self.atoms).and_then(|window| {
            let old = std::mem::replace(&mut self.window, window);
            self.conn.destroy_window(old)?;
            Ok(())
        });
        // A connection lost meanwhile ends the session at the next event.
        if renewed.is_err() {
            return Unread::Failed;
        }
        why
    }

    /// Reads each copy made by any window but `ours`, and passes it on,
    /// until the connection is lost.
    fn watch(&mut self, clipboard: &Clipboard, ours: Window) -> ConnectionError {
        loop {
            match self.next(None) {
                Ok(Some(event)) => self.note(&event),
                Ok(None) => {}
                Err(err) => return err,
            }
            // Copies made while one is read leave only the newest to read,
            // as the others are gone from the clipboard already.
            while let Some(owner) = self.copied.take() {
                // An owner of `NONE` is an application gone, taking its copy
                // with it.
                if owner == ours || owner == NONE {
                    continue;
                }
                if let Some(copy) = self.read_copy(clipboard) {
                    clipboard.copied(copy);
                }
            }
        }
    }

    /// Takes note of a copy.
    fn note(&mut self, event: &Event) {
        if let Event::XfixesSelectionNotify(notify) = event
            && notify.selection == self.atoms.CLIPBOARD
        {
            self.copied = Some(notify.owner);
        }
    }

    /// The next event, waiting no longer than `timeout` for it, or for ever
    /// with none. Sleeps in `poll` rather than in x11rb, which waits for ever.
    fn next(&self, timeout: Option<Duration>) -> Result<Option<Event>, ConnectionError> {
        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        self.conn.flush()?;
        loop {
            if let Some(event) = self.conn.poll_for_event()? {
                return Ok(Some(event));
            }
            let wait = match deadline {
                None => -1,
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Ok(None);
                    }
                    left.as_millis().max(1) as libc::c_int
                }
            };
            let mut poll = libc::pollfd {
                fd: self.conn.stream().as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: poll reads and writes only the one pollfd it is given.
            if unsafe { libc::poll(&mut poll, 1, wait) } < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() != ErrorKind::Interrupted {
                    return Err(err.into());
                }
            }
        }
    }

    /// The first event `wanted` picks out, noting any copy made meanwhile,
    /// or `None` once the application has been quiet too long.
    fn wait_for<T>(&mut self, wanted: impl Fn(&Event) -> Option<T>) -> Result<Option<T>, Unread> {
        let deadline = Instant::now() + READ_TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let Some(event) = self.next(Some(left)).map_err(|_| Unread::Failed)? else {
                return Ok(None);
            };
            if let Some(found) = wanted(&event) {
                return Ok(Some(found));
            }
            self.note(&event);
        }
    }

    /// What was copied, or `None` when it is nothing tether shares or the
    /// item tether itself put there.
    fn read_copy(&mut self, clipboard: &Clipboard) -> Option<Copy> {
        let targets = self.targets().ok()?;
        let mimes: Vec<String> = targets.iter().map(|(_, name)| name.clone()).collect();
        clipboard::read_copy(clipboard, &mimes, |mime, max| {
            let (target, _) = targets
                .iter()
                .find(|(_, name)| name == mime)
                .ok_or(Unread::Failed)?;
            self.read(*target, max)
        })
    }

    /// The types the copy is offered in, by atom and name.
    fn targets(&mut self) -> Result<Vec<(Atom, String)>, Unread> {
        let bytes = self.read(self.atoms.TARGETS, MAX_TARGETS)?;
        let atoms: Vec<Atom> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|atom| u32::from_ne_bytes(*atom))
            .collect();
        // Asked for together, so the names take one round trip.
        let cookies = atoms
            .iter()
            .map(|&atom| self.conn.get_atom_name(atom))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Unread::Failed)?;
        Ok(atoms
            .into_iter()
            .zip(cookies)
            .filter_map(|(atom, cookie)| {
                let name = cookie.reply().ok()?.name;
                Some((atom, String::from_utf8(name).ok()?))
            })
            .collect())
    }

    /// What the owner of the copy hands over as `target`, up to `max` bytes.
    fn read(&mut self, target: Atom, max: usize) -> Result<Vec<u8>, Unread> {
        let (window, property, clipboard) =
            (self.window, self.atoms.TETHER_COPY, self.atoms.CLIPBOARD);
        let failed = |_| Unread::Failed;
        // What a read given up on may have left.
        self.conn
            .delete_property(window, property)
            .map_err(failed)?;
        self.conn
            .convert_selection(window, clipboard, target, property, CURRENT_TIME)
            .map_err(failed)?;
        let handed = self.wait_for(|event| match event {
            Event::SelectionNotify(notify)
                if notify.requestor == window
                    && notify.selection == clipboard
                    && notify.target == target =>
            {
                Some(notify.property)
            }
            _ => None,
        })?;
        let Some(property) = handed else {
            return Err(self.give_up(Unread::Failed));
        };
        // `NONE` is the owner saying it has nothing of that type.
        if property == NONE {
            return Err(Unread::Failed);
        }
        let head = self.property(false, property, 0)?;
        if head.type_ == self.atoms.INCR {
            return self
                .read_pieces(property, max)
                .map_err(|why| self.give_up(why));
        }
        let len = head.bytes_after as usize;
        if len > max {
            let _ = self.conn.delete_property(window, property);
            return Err(Unread::TooLarge);
        }
        Ok(self.property(true, property, len)?.value)
    }

    /// A copy handed over by INCR, a piece at a time: each piece is the
    /// property's new value, the next coming once tether deletes it, and an
    /// empty one ends it.
    fn read_pieces(&mut self, property: Atom, max: usize) -> Result<Vec<u8>, Unread> {
        let window = self.window;
        // Deleting the INCR the owner left asks for the first piece.
        self.conn
            .delete_property(window, property)
            .map_err(|_| Unread::Failed)?;
        let mut bytes = Vec::new();
        loop {
            let piece = self.wait_for(|event| match event {
                Event::PropertyNotify(notify)
                    if notify.window == window
                        && notify.atom == property
                        && notify.state == Property::NEW_VALUE =>
                {
                    Some(())
                }
                _ => None,
            })?;
            if piece.is_none() {
                return Err(Unread::Failed);
            }
            let piece = self.property(true, property, usize::MAX)?.value;
            if piece.is_empty() {
                return Ok(bytes);
            }
            if bytes.len() + piece.len() > max {
                return Err(Unread::TooLarge);
            }
            bytes.extend_from_slice(&piece);
        }
    }

    /// The property on tether's window, up to `len` bytes of it, deleted
    /// once read whole if `delete`.
    fn property(
        &self,
        delete: bool,
        property: Atom,
        len: usize,
    ) -> Result<x11rb::protocol::xproto::GetPropertyReply, Unread> {
        // In 4-byte units, as X11 counts a property's length.
        let units = u32::try_from(len.div_ceil(4)).unwrap_or(u32::MAX);
        self.conn
            .get_property(delete, self.window, property, AtomEnum::ANY, 0, units)
            .map_err(|_| Unread::Failed)?
            .reply()
            .map_err(|_| Unread::Failed)
    }
}

/// The connection that owns the clipboard while tether holds an item from
/// elsewhere there, and hands it to each application pasting it.
struct Owner {
    conn: Arc<RustConnection>,
    window: Window,
    atoms: Atoms,
    clipboard: Arc<Clipboard>,
    /// The item tether holds the clipboard with, `None` once something else
    /// is copied.
    held: Mutex<Option<Held>>,
    /// Pastes handed over by INCR, under way, by the pasting window and the
    /// property they go in.
    sending: Mutex<HashMap<(Window, Atom), Sending>>,
}

/// An item on the clipboard, with the atom of each type it is offered in.
struct Held {
    item: Arc<Item>,
    types: Vec<(Atom, String)>,
}

/// A paste going by INCR.
struct Sending {
    /// Its type, as the pasting application asked for it.
    target: Atom,
    bytes: Vec<u8>,
    sent: usize,
    /// When it began, or the application last took a piece.
    progressed: Instant,
}

impl Owner {
    fn new(
        conn: Arc<RustConnection>,
        screen: usize,
        clipboard: Arc<Clipboard>,
    ) -> anyhow::Result<Owner> {
        let atoms = Atoms::new(conn.as_ref())?.reply()?;
        let window = window(&conn, screen, EventMask::NO_EVENT)?;
        conn.flush()?;
        Ok(Owner {
            conn,
            window,
            atoms,
            clipboard,
            held: Mutex::default(),
            sending: Mutex::default(),
        })
    }

    /// Puts `item` on the clipboard, offered in every type
    /// [`clipboard::offers`] names, until something else is copied.
    fn set(&self, item: Arc<Item>) -> Result<(), String> {
        let mimes = clipboard::offers(&item);
        let failed =
            |err: &dyn std::fmt::Display| format!("could not set the X11 clipboard: {err}");
        let cookies = mimes
            .iter()
            .map(|mime| self.conn.intern_atom(false, mime.as_bytes()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| failed(&err))?;
        let mut types = Vec::with_capacity(mimes.len());
        for (cookie, mime) in cookies.into_iter().zip(mimes) {
            types.push((cookie.reply().map_err(|err| failed(&err))?.atom, mime));
        }
        // Held while the clipboard is taken, so a clear of the item before
        // cannot drop this one.
        let mut held = self.held.lock().unwrap();
        *held = Some(Held { item, types });
        let owner = self
            .conn
            .set_selection_owner(self.window, self.atoms.CLIPBOARD, CURRENT_TIME)
            .map_err(|err| failed(&err))
            .and_then(|_| {
                self.conn
                    .get_selection_owner(self.atoms.CLIPBOARD)
                    .map_err(|err| failed(&err))
            })?
            .reply()
            .map_err(|err| failed(&err))?
            .owner;
        if owner != self.window {
            *held = None;
            return Err("could not set the X11 clipboard: another application holds it".into());
        }
        Ok(())
    }

    /// Answers each paste, until the connection is lost.
    fn serve(self: &Arc<Self>) {
        loop {
            let Ok(event) = self.conn.wait_for_event() else {
                return;
            };
            // Pastes left waiting are given up on as tether wakes for
            // another, so none is held long past SEND_IDLE while pastes go
            // on, and nothing wakes tether only to look.
            if matches!(event, Event::SelectionRequest(_) | Event::PropertyNotify(_)) {
                let idle =
                    |_: &(Window, Atom), paste: &Sending| paste.progressed.elapsed() > SEND_IDLE;
                if self
                    .give_up(&mut self.sending.lock().unwrap(), idle)
                    .is_err()
                {
                    return;
                }
            }
            let served = match event {
                Event::SelectionRequest(request) => self.request(request),
                Event::SelectionClear(clear) if clear.selection == self.atoms.CLIPBOARD => {
                    self.cleared()
                }
                Event::PropertyNotify(notify) if notify.state == Property::DELETE => {
                    self.next_piece(notify.window, notify.atom)
                }
                // A window gone mid-paste takes the rest of it with it.
                Event::DestroyNotify(destroyed) => {
                    self.sending
                        .lock()
                        .unwrap()
                        .retain(|(window, _), _| *window != destroyed.window);
                    Ok(())
                }
                _ => Ok(()),
            };
            if served.is_err() {
                return;
            }
        }
    }

    /// An application pasting: tells it the types the item comes in, or
    /// hands the item over in one, on a thread of its own, so a slow
    /// paste, or an image's fetch, holds up nothing.
    fn request(self: &Arc<Self>, request: SelectionRequestEvent) -> Result<(), ConnectionError> {
        // An application predating ICCCM names no property, meaning the
        // target's own.
        let property = if request.property == NONE {
            request.target
        } else {
            request.property
        };
        let held = self.held.lock().unwrap();
        let Some(held) = held
            .as_ref()
            .filter(|_| request.selection == self.atoms.CLIPBOARD)
        else {
            return self.answer(&request, NONE);
        };
        if request.target == self.atoms.TARGETS {
            let targets: Vec<Atom> = std::iter::once(self.atoms.TARGETS)
                .chain(held.types.iter().map(|(atom, _)| *atom))
                .collect();
            self.conn.change_property32(
                PropMode::REPLACE,
                request.requestor,
                property,
                AtomEnum::ATOM,
                &targets,
            )?;
            return self.answer(&request, property);
        }
        let Some((_, mime)) = held.types.iter().find(|(atom, _)| *atom == request.target) else {
            return self.answer(&request, NONE);
        };
        let (owner, item, mime) = (Arc::clone(self), Arc::clone(&held.item), mime.clone());
        thread::spawn(move || {
            // A paste the application gave up on is not tether's to report.
            let _ = owner.hand_over(&request, property, &item, &mime);
        });
        Ok(())
    }

    /// Hands `item` as `mime` to the application that asked, in one piece
    /// or, too large for one, by INCR.
    fn hand_over(
        &self,
        request: &SelectionRequestEvent,
        property: Atom,
        item: &Item,
        mime: &str,
    ) -> Result<(), ConnectionError> {
        let bytes = match clipboard::paste(&self.clipboard, item, mime) {
            Ok(bytes) => bytes,
            Err(reason) => {
                eprintln!("tether: could not paste the image: {reason}");
                return self.answer(request, NONE);
            }
        };
        let window = request.requestor;
        if bytes.len() <= PIECE {
            self.conn.change_property8(
                PropMode::REPLACE,
                window,
                property,
                request.target,
                &bytes,
            )?;
            return self.answer(request, property);
        }
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        {
            let mut sending = self.sending.lock().unwrap();
            if sending.len() >= MAX_SENDING
                && let Some(longest) = sending
                    .iter()
                    .min_by_key(|(_, paste)| paste.progressed)
                    .map(|(key, _)| *key)
            {
                self.give_up(&mut sending, |key, _| *key == longest)?;
            }
            // Noted before the application can ask for the first piece.
            sending.insert(
                (window, property),
                Sending {
                    target: request.target,
                    bytes,
                    sent: 0,
                    progressed: Instant::now(),
                },
            );
        }
        // Its property changes, to send each piece once it deleted the last,
        // and its going, to give up on the rest. A window gone already says
        // nothing of going, so its paste is dropped here, not held for ever.
        let watched = self.conn.change_window_attributes(
            window,
            &ChangeWindowAttributesAux::new()
                .event_mask(EventMask::PROPERTY_CHANGE | EventMask::STRUCTURE_NOTIFY),
        )?;
        if let Err(err) = watched.check() {
            self.sending.lock().unwrap().remove(&(window, property));
            return match err {
                ReplyError::ConnectionError(err) => Err(err),
                ReplyError::X11Error(_) => Ok(()),
            };
        }
        // Its size, at least, as INCR asks.
        self.conn.change_property32(
            PropMode::REPLACE,
            window,
            property,
            self.atoms.INCR,
            &[len],
        )?;
        self.answer(request, property)
    }

    /// Something else was copied, so tether no longer offers its item.
    fn cleared(&self) -> Result<(), ConnectionError> {
        let mut held = self.held.lock().unwrap();
        // A clear can come after tether took the clipboard back with another
        // item, so only the owner now says whether it is still held.
        let owner = match self.conn.get_selection_owner(self.atoms.CLIPBOARD)?.reply() {
            Ok(reply) => reply.owner,
            Err(ReplyError::ConnectionError(err)) => return Err(err),
            Err(ReplyError::X11Error(_)) => return Ok(()),
        };
        if owner != self.window {
            *held = None;
        }
        Ok(())
    }

    /// The pasting window deleted the last piece of a paste going by INCR:
    /// the next piece, or the empty one that ends it.
    fn next_piece(&self, window: Window, property: Atom) -> Result<(), ConnectionError> {
        let mut sending = self.sending.lock().unwrap();
        let Some(paste) = sending.get_mut(&(window, property)) else {
            return Ok(());
        };
        let end = (paste.sent + PIECE).min(paste.bytes.len());
        let piece = &paste.bytes[paste.sent..end];
        self.conn
            .change_property8(PropMode::REPLACE, window, property, paste.target, piece)?;
        if piece.is_empty() {
            self.give_up(&mut sending, |key, _| *key == (window, property))?;
        } else {
            paste.sent = end;
            paste.progressed = Instant::now();
        }
        self.conn.flush()
    }

    /// Drops the pastes going by INCR that `done` picks out, finished or
    /// given up on, and stops watching each window left with none, as every
    /// change of its properties would wake tether.
    fn give_up(
        &self,
        sending: &mut HashMap<(Window, Atom), Sending>,
        done: impl Fn(&(Window, Atom), &Sending) -> bool,
    ) -> Result<(), ConnectionError> {
        let windows: Vec<Window> = sending
            .extract_if(|key, paste| done(key, paste))
            .map(|((window, _), _)| window)
            .collect();
        for window in windows {
            if !sending.keys().any(|(other, _)| *other == window) {
                // A window gone already answers with an error, which serve
                // passes over.
                self.conn.change_window_attributes(
                    window,
                    &ChangeWindowAttributesAux::new().event_mask(EventMask::NO_EVENT),
                )?;
            }
        }
        self.conn.flush()
    }

    /// Tells the pasting application its paste is in `property`, or, with
    /// `NONE`, that there is nothing to paste.
    fn answer(
        &self,
        request: &SelectionRequestEvent,
        property: Atom,
    ) -> Result<(), ConnectionError> {
        let notify = SelectionNotifyEvent {
            response_type: SELECTION_NOTIFY_EVENT,
            sequence: 0,
            time: request.time,
            requestor: request.requestor,
            selection: request.selection,
            target: request.target,
            property,
        };
        self.conn
            .send_event(false, request.requestor, EventMask::NO_EVENT, notify)?;
        self.conn.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An Xauthority entry, as xauth writes one.
    fn entry(family: u16, address: &str, number: &str, name: &[u8], data: &[u8]) -> Vec<u8> {
        let mut entry = family.to_be_bytes().to_vec();
        for field in [address.as_bytes(), number.as_bytes(), name, data] {
            entry.extend((field.len() as u16).to_be_bytes());
            entry.extend(field);
        }
        entry
    }

    const LOCAL: u16 = 256;
    const WILD: u16 = 65535;
    const INTERNET: u16 = 0;

    fn data(found: Option<(Vec<u8>, Vec<u8>)>) -> Option<Vec<u8>> {
        found.map(|(name, data)| {
            assert_eq!(name, COOKIE);
            data
        })
    }

    #[test]
    fn the_cookie_is_the_one_libxau_would_choose() {
        let file = [
            entry(INTERNET, "laptop", "0", COOKIE, b"tcp"),
            entry(LOCAL, "old-name", "0", COOKIE, b"other local"),
            entry(LOCAL, "laptop", "1", COOKIE, b"other display"),
            entry(LOCAL, "laptop", "0", b"XDM-AUTHORIZATION-1", b"other kind"),
            entry(WILD, "", "0", COOKIE, b"wild"),
            entry(LOCAL, "laptop", "0", COOKIE, b"this machine"),
        ]
        .concat();
        assert_eq!(
            data(find_cookie(&file, 0, b"laptop")).as_deref(),
            Some(&b"this machine"[..])
        );
        // Without one for this machine by name, one for anywhere.
        assert_eq!(
            data(find_cookie(&file, 0, b"renamed")).as_deref(),
            Some(&b"wild"[..])
        );
        // Without either, one for this machine by a name it once had.
        let file = [
            entry(INTERNET, "laptop", "0", COOKIE, b"tcp"),
            entry(LOCAL, "old-name", "0", COOKIE, b"other local"),
        ]
        .concat();
        assert_eq!(
            data(find_cookie(&file, 0, b"laptop")).as_deref(),
            Some(&b"other local"[..])
        );
        // An entry with no display number is for every display.
        let file = entry(LOCAL, "laptop", "", COOKIE, b"any display");
        assert_eq!(
            data(find_cookie(&file, 7, b"laptop")).as_deref(),
            Some(&b"any display"[..])
        );
        assert_eq!(find_cookie(&file[..0], 0, b"laptop"), None);
    }

    #[test]
    fn a_broken_xauthority_gives_no_cookie_or_what_came_before_the_break() {
        let whole = entry(LOCAL, "laptop", "0", COOKIE, b"cookie");
        // Cut anywhere inside its only entry.
        for len in 1..whole.len() {
            assert_eq!(
                find_cookie(&whole[..len], 0, b"laptop"),
                None,
                "cut at {len}"
            );
        }
        // A length running past the end.
        let mut long = whole.clone();
        long[2] = 0xff;
        assert_eq!(find_cookie(&long, 0, b"laptop"), None);
        // An entry cut short after a whole one keeps the whole one.
        let file = [
            whole.clone(),
            entry(WILD, "", "0", COOKIE, b"cut")[..9].to_vec(),
        ]
        .concat();
        assert_eq!(
            data(find_cookie(&file, 0, b"laptop")).as_deref(),
            Some(&b"cookie"[..])
        );
        assert_eq!(find_cookie(&[0xff; 3], 0, b"laptop"), None);
    }

    #[test]
    fn display_names_a_socket_on_this_machine_or_is_refused() {
        for (name, socket, number, screen) in [
            (":0", "/tmp/.X11-unix/X0", 0, 0),
            (":1.0", "/tmp/.X11-unix/X1", 1, 0),
            (":2.1", "/tmp/.X11-unix/X2", 2, 1),
            ("unix:0", "/tmp/.X11-unix/X0", 0, 0),
            ("unix/:3", "/tmp/.X11-unix/X3", 3, 0),
        ] {
            let display = Display::parse(name).unwrap_or_else(|why| panic!("{name}: {why}"));
            assert_eq!(display.socket, Path::new(socket), "{name}");
            assert_eq!((display.number, display.screen), (number, screen), "{name}");
        }
        for name in [
            "localhost:0",
            "laptop:0",
            "tcp/laptop:0",
            "tcp/:0",
            "inet6/[::1]:0",
        ] {
            let why = Display::parse(name)
                .err()
                .unwrap_or_else(|| panic!("{name} taken"));
            assert!(why.contains("is not on this machine"), "{name}: {why}");
        }
        // A socket's path, which Xlib takes but GNOME never sets, is not
        // one tether can tell the display's number from.
        for name in [
            "",
            "0",
            ":",
            ":x",
            ":0.",
            ":0.x",
            ":99999",
            "/tmp/.X11-unix/X0",
        ] {
            let why = Display::parse(name)
                .err()
                .unwrap_or_else(|| panic!("{name:?} taken"));
            assert!(why.contains("is not a display"), "{name:?}: {why}");
        }
    }

    /// An X server binds its socket, which is when inotify sees it created,
    /// and only then listens on it; a wait that lands in between must still
    /// end once the server listens, as no second creation will come.
    #[test]
    fn a_wait_ends_once_a_socket_made_before_its_server_listens_takes_connections() {
        use std::os::fd::{FromRawFd, OwnedFd};
        use std::os::unix::ffi::OsStrExt;

        let dir = std::env::temp_dir().join(format!("tether-x11-wait-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let socket = dir.join("X5");
        let _ = std::fs::remove_file(&socket);

        // SAFETY: socket returns a new descriptor, which OwnedFd then owns.
        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0, "{}", std::io::Error::last_os_error());
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: an all-zero sockaddr_un is valid, and the path written
        // into it is shorter than sun_path.
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let path = socket.as_os_str().as_bytes();
        assert!(path.len() < addr.sun_path.len());
        for (to, from) in addr.sun_path.iter_mut().zip(path) {
            *to = *from as libc::c_char;
        }
        let len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
        // SAFETY: addr is a sockaddr_un of the length given.
        let bound = unsafe { libc::bind(fd.as_raw_fd(), (&raw const addr).cast(), len) };
        assert_eq!(bound, 0, "{}", std::io::Error::last_os_error());

        let (done, waited) = std::sync::mpsc::channel();
        {
            let socket = socket.clone();
            thread::spawn(move || done.send(wait(&socket).map_err(|e| format!("{e:#}"))));
        }
        thread::sleep(Duration::from_millis(300));
        // SAFETY: fd is a bound socket this test owns.
        assert_eq!(unsafe { libc::listen(fd.as_raw_fd(), 1) }, 0);

        let ended = waited.recv_timeout(Duration::from_secs(3));
        let _ = std::fs::remove_dir_all(&dir);
        ended
            .expect("the wait did not end once the server listened")
            .expect("the wait failed");
    }

    /// A socket left by a server since gone refuses for good, so a wait
    /// finding one sleeps until the next server makes it anew, which it does
    /// by removing the old one and binding its own.
    #[test]
    fn a_wait_on_a_socket_left_by_a_dead_server_ends_once_a_new_server_makes_it() {
        use std::os::unix::net::UnixListener;

        let dir = std::env::temp_dir().join(format!("tether-x11-stale-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let socket = dir.join("X6");
        let _ = std::fs::remove_file(&socket);
        drop(UnixListener::bind(&socket).unwrap());
        assert!(socket.exists());

        let (done, waited) = std::sync::mpsc::channel();
        {
            let socket = socket.clone();
            thread::spawn(move || done.send(wait(&socket).map_err(|e| format!("{e:#}"))));
        }
        let early = waited.recv_timeout(LISTENING + Duration::from_millis(500));

        std::fs::remove_file(&socket).unwrap();
        let _server = UnixListener::bind(&socket).unwrap();
        let ended = waited.recv_timeout(Duration::from_secs(3));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            early.is_err(),
            "the wait ended while only the old socket was there: {early:?}"
        );
        ended
            .expect("the wait did not end once a new server made the socket")
            .expect("the wait failed");
    }
}
