//! The shared clipboard: text and images copied on one connected machine
//! paste on every other, and on the server.
//!
//! Each machine's `tether connect` watches its own clipboard (on Linux,
//! [`crate::wayland`], or [`crate::x11`] on a desktop such as GNOME whose
//! Wayland clipboard cannot be watched) and sends what is copied to the hub on the server,
//! which keeps the newest item and sends it on to every other machine, each
//! of which puts it on its own clipboard. Nothing runs between copies.
//!
//! An image's bytes go to the hub as soon as it is copied, since the server
//! is where it is pasted, but every other machine is sent only its header,
//! and fetches the bytes when something there pastes it
//! ([`crate::images`]).
//!
//! Three rules keep that from going wrong:
//!
//! - **Newest wins.** Every item carries its origin and a stamp from a
//!   hybrid logical clock (see [`Clip::stamp`]); the hub and each machine
//!   take an item only when it is newer than the one they hold.
//! - **No echo.** Putting an item on the clipboard is itself a change the
//!   watcher sees. A machine remembers the hash of the item it holds, and a
//!   change to the same text and image is not a new copy, which also covers
//!   a clipboard manager such as Klipper offering the same item again.
//!   Each watcher also offers a [`MARKER`] with every item tether sets, by
//!   which it knows the item when it comes back without reading it.
//! - **Secrets stay.** A password manager marks what it copies with
//!   `x-kde-passwordManagerHint: secret`, and such an item never leaves the
//!   machine.

// Copies are watched for only on Linux so far; elsewhere the half that
// sends them has no caller yet, though it builds, so it keeps building.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::hash::{DefaultHasher, Hasher};
use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;

use crate::config;
use crate::hub::answer;
use crate::images::{self, MAX_IMAGE, Store};
use crate::link::Link;
use crate::protocol::{Ack, Blob, Clip, Image, Request};

/// Text longer than this is compressed: shorter, and the frame header and a
/// zstd frame's own cost leave too little to gain.
const PACK_OVER: usize = 1024;
/// The most text a clip unpacks to: what a link message can carry at all, so
/// a small packed clip cannot unpack to fill the memory.
const MAX_TEXT: usize = 64 * 1024 * 1024;

/// What KeePassXC, KWallet and other password managers offer alongside a
/// password, with the value `secret`, on Wayland and X11 alike.
pub const SECRET_HINT: &str = "x-kde-passwordManagerHint";
/// The image type read when a copy offers it, as screenshot tools do and
/// what a paste most often asks for; else the first `image/` type offered.
const PNG: &str = "image/png";
/// What tether offers alongside every item it puts on the clipboard, with
/// the item's [`key`] in hex, so the watcher knows the item when it, or a
/// clipboard manager offering it again, comes back, without reading an
/// image whose bytes it would first have to fetch.
pub const MARKER: &str = "application/x-tether-item";
/// The most text read from the clipboard: as much as one link message holds.
pub const MAX_READ: usize = 64 * 1024 * 1024;

/// The ways applications offer text, the best first. tether offers all of
/// them when it sets the clipboard, so every application finds one it reads.
pub const TEXT: [&str; 5] = [
    "text/plain;charset=utf-8",
    "UTF8_STRING",
    "text/plain",
    "TEXT",
    "STRING",
];

/// Whether a paste asking for `mime` wants text: one of [`TEXT`], in any
/// case, or `text`, as `wl-paste --type text` asks.
pub fn is_text(mime: &str) -> bool {
    mime == "text" || TEXT.iter().any(|text| text.eq_ignore_ascii_case(mime))
}

/// What this machine knows of its own clipboard, and the rules that decide
/// what crosses. Kept apart from Wayland and the link so the rules can be
/// tested alone.
#[derive(Debug, Default)]
pub struct Sync {
    /// The newest stamp this machine has made or seen.
    clock: u64,
    /// The item on this machine's clipboard, as far as tether knows: the
    /// last copy made here, or the last item put there from elsewhere, by
    /// its [`Clip::key`].
    current: Option<(u64, String)>,
    /// That item's hash, `None` for a secret.
    hash: Option<u64>,
}

/// Why a change on this machine's clipboard is not sent.
#[derive(Debug, PartialEq, Eq)]
pub enum Kept {
    /// A password manager marked it secret.
    Secret,
    /// `tether clipboard pause` is in effect.
    Paused,
    /// It is the text already there: the change tether's own setting caused,
    /// or a clipboard manager offering it again.
    Same,
    /// Nothing was copied.
    Empty,
    /// An image over [`MAX_IMAGE`], which the link cannot carry, with no
    /// text to send in its place.
    TooLarge,
}

impl Sync {
    /// A change on this machine's clipboard to `text` and `image`, at
    /// `now_ms`: the clip to send, or why it stays here. One `withheld`, such
    /// as a secret, whose text is never read, stays whatever it holds.
    pub fn copied(
        &mut self,
        me: &str,
        text: &[u8],
        image: Option<Image>,
        withheld: Option<Kept>,
        paused: bool,
        now_ms: u64,
    ) -> Result<Clip, Kept> {
        let hash = withheld.is_none().then(|| key(text, image.as_ref()));
        if withheld.is_none() {
            if text.is_empty() && image.is_none() {
                return Err(Kept::Empty);
            }
            if hash == self.hash {
                return Err(Kept::Same);
            }
        }
        // Even a copy that stays here is the newest item on this machine, so
        // an older one still on its way from elsewhere does not replace it.
        // Saturating, so a stamp at the clock's end from a broken machine
        // cannot overflow it: copies then tie on the stamp, and the origin
        // decides, the same on every machine.
        let stamp = now_ms.max(self.clock.saturating_add(1));
        self.clock = stamp;
        self.current = Some((stamp, me.to_owned()));
        self.hash = hash;
        if let Some(kept) = withheld {
            return Err(kept);
        }
        if paused {
            return Err(Kept::Paused);
        }
        Ok(Clip {
            image,
            ..Clip::pack(me, stamp, text)
        })
    }

    /// A clip from another machine, unpacked to `text`: whether to put it on
    /// this machine's clipboard. An item older than the one there is not,
    /// for the newer one is already on its way to every machine.
    pub fn received(&mut self, clip: &Clip, text: &[u8], paused: bool) -> bool {
        self.clock = self.clock.max(clip.stamp);
        if paused {
            return false;
        }
        if self
            .current
            .as_ref()
            .is_some_and(|(stamp, origin)| (*stamp, origin.as_str()) >= clip.key())
        {
            return false;
        }
        self.current = Some((clip.stamp, clip.origin.clone()));
        self.hash = Some(key(text, clip.image.as_ref()));
        true
    }

    /// Whether the item with this [`key`] is the one on this machine's
    /// clipboard.
    pub fn holds(&self, key: u64) -> bool {
        self.hash == Some(key)
    }
}

/// A hash to recognise an item this process has already handled: its text
/// and its image's hash. Only ever compared within the process, so std's
/// SipHash, fast on text and needing no dependency, will do; a cryptographic
/// hash buys nothing here.
pub fn key(text: &[u8], image: Option<&Image>) -> u64 {
    let mut hasher = DefaultHasher::new();
    hasher.write(text);
    if let Some(image) = image {
        hasher.write_u8(1);
        hasher.write(&image.hash);
    }
    hasher.finish()
}

impl Clip {
    /// A clip of `text`, compressed when that is worth it.
    pub fn pack(origin: &str, stamp: u64, text: &[u8]) -> Clip {
        let packed = (text.len() > PACK_OVER).then(|| {
            ruzstd::encoding::compress_to_vec(text, ruzstd::encoding::CompressionLevel::Fastest)
        });
        let (packed, data) = match packed {
            Some(packed) if packed.len() < text.len() => (true, packed),
            _ => (false, text.to_vec()),
        };
        Clip {
            origin: origin.to_owned(),
            stamp,
            packed,
            data,
            image: None,
        }
    }

    /// The text, unpacked.
    pub fn text(&self) -> Result<Vec<u8>, String> {
        let text = if self.packed {
            let decoder = ruzstd::decoding::StreamingDecoder::new(self.data.as_slice())
                .map_err(|err| format!("the copied text could not be unpacked: {err}"))?;
            let mut text = Vec::new();
            decoder
                .take(MAX_TEXT as u64 + 1)
                .read_to_end(&mut text)
                .map_err(|err| format!("the copied text could not be unpacked: {err}"))?;
            if text.len() > MAX_TEXT {
                return Err("the copied text is too large".into());
            }
            text
        } else {
            self.data.clone()
        };
        if std::str::from_utf8(&text).is_err() {
            return Err("the copied text is not UTF-8".into());
        }
        Ok(text)
    }
}

/// An item from another machine, to put on this one's clipboard.
pub struct Item {
    /// UTF-8 text, empty when there is none.
    pub text: Vec<u8>,
    /// An image, whose bytes [`Clipboard::image`] fetches when it is pasted.
    pub image: Option<Image>,
    /// Its [`key`], by which the watcher knows it when it comes back.
    pub key: u64,
}

/// Puts an item on this machine's clipboard.
pub type Setter = Box<dyn Fn(Arc<Item>) -> Result<(), String> + Send + std::marker::Sync>;

/// A copy on this machine, as the watcher read it.
#[derive(Debug, Default)]
pub struct Copy {
    /// A password manager marked it secret, so none of it was read.
    pub secret: bool,
    pub text: Vec<u8>,
    /// An image, by its type and bytes.
    pub image: Option<(String, Vec<u8>)>,
    /// An image was offered but not read, being over [`MAX_IMAGE`].
    pub too_large: bool,
}

/// Why nothing was read of a type a copy offers.
pub enum Unread {
    /// Over the most asked for.
    TooLarge,
    /// The application gave nothing, or took too long.
    Failed,
}

/// What was copied, from the types a copy is offered in and a way to read
/// one of them up to a size, or `None` when it is nothing tether shares or
/// the item tether itself put there. Every watcher reads through this, so
/// the secret, echo and image rules are the same on each.
pub fn read_copy(
    clipboard: &Clipboard,
    mimes: &[String],
    mut read: impl FnMut(&str, usize) -> Result<Vec<u8>, Unread>,
) -> Option<Copy> {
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
        && let Ok(key) = read(MARKER, 64)
        && let Some(key) = std::str::from_utf8(&key)
            .ok()
            .and_then(|key| u64::from_str_radix(key, 16).ok())
        && clipboard.holds(key)
    {
        return None;
    }
    let mut copy = Copy::default();
    if let Some(text) = TEXT.iter().find(|text| offers(text))
        && let Ok(text) = read(text, MAX_READ)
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
        match read(mime, MAX_IMAGE) {
            Ok(bytes) if !bytes.is_empty() => copy.image = Some((mime.to_owned(), bytes)),
            Err(Unread::TooLarge) => copy.too_large = true,
            _ => {}
        }
    }
    // Not text or an image, such as files, which tether does not share.
    (!copy.text.is_empty() || copy.image.is_some() || copy.too_large).then_some(copy)
}

/// The types `item` is offered in when tether puts it on the clipboard: its
/// text as every text type, its image as the type it was copied as, and
/// the [`MARKER`].
pub fn offers(item: &Item) -> Vec<String> {
    let text: &[&str] = if item.text.is_empty() { &[] } else { &TEXT };
    text.iter()
        .map(|mime| (*mime).to_owned())
        .chain(item.image.as_ref().map(|image| image.mime.clone()))
        .chain([MARKER.to_owned()])
        .collect()
}

/// What an application pasting `item` as `mime`, one of its [`offers`],
/// is given; an image is fetched now, when it is first pasted.
pub fn paste(clipboard: &Clipboard, item: &Item, mime: &str) -> Result<Vec<u8>, String> {
    match &item.image {
        _ if mime == MARKER => Ok(format!("{:x}", item.key).into_bytes()),
        Some(image) if image.mime == mime => clipboard.image(image),
        _ => Ok(item.text.clone()),
    }
}

/// This machine's clipboard as `tether connect` shares it: the rules, the
/// link to the server while there is one, and the way to set the clipboard
/// while a watcher runs.
pub struct Clipboard {
    me: String,
    sync: Mutex<Sync>,
    link: Mutex<Option<Arc<Link>>>,
    setter: Mutex<Option<Setter>>,
    /// The images this machine copied or fetched, `None` when the runtime
    /// directory cannot hold them, so every paste fetches.
    cache: Option<Store>,
    /// Held while an image is fetched, so a second paste of it waits and
    /// finds it in the cache rather than fetching it again.
    fetching: Mutex<()>,
    /// Held while an image may be sent to the server, so a screenshot
    /// Spectacle both saves and copies crosses once: whichever asks second
    /// finds the server holds it.
    sending: Arc<Mutex<()>>,
}

impl Clipboard {
    /// Starts watching this machine's clipboard, where tether can.
    pub fn start(me: String) -> Arc<Clipboard> {
        let cache = Store::cache()
            .inspect_err(|err| eprintln!("tether: images will not be cached: {err:#}"))
            .ok();
        let clipboard = Arc::new(Clipboard {
            me,
            sync: Mutex::default(),
            link: Mutex::default(),
            setter: Mutex::default(),
            cache,
            fetching: Mutex::default(),
            sending: Arc::default(),
        });
        #[cfg(target_os = "linux")]
        {
            let watching = Arc::clone(&clipboard);
            thread::spawn(move || crate::wayland::watch(&watching));
        }
        #[cfg(not(target_os = "linux"))]
        write_status("off: tether shares the clipboard only on Linux for now");
        clipboard
    }

    /// The link to the server, while connected.
    pub fn connected(&self, link: Option<Arc<Link>>) {
        *self.link.lock().unwrap() = link;
    }

    /// The link to the server, `None` while not connected.
    pub fn link(&self) -> Option<Arc<Link>> {
        self.link.lock().unwrap().clone()
    }

    /// How to set the clipboard, while a watcher runs.
    pub fn watching(&self, setter: Option<Setter>) {
        *self.setter.lock().unwrap() = setter;
    }

    /// Something was copied on this machine. Sends it to the server unless
    /// it is to stay here; a copy made while not connected stays here too.
    pub fn copied(&self, copy: Copy) {
        if copy.too_large {
            eprintln!(
                "tether: an image over {} MiB was copied, which is too large to share",
                MAX_IMAGE >> 20
            );
        }
        let image = copy.image.as_ref().map(|(mime, bytes)| Image {
            hash: images::hash(bytes),
            mime: mime.clone(),
            size: bytes.len() as u64,
        });
        let withheld = if copy.secret {
            Some(Kept::Secret)
        } else if copy.too_large && copy.text.is_empty() {
            Some(Kept::TooLarge)
        } else {
            None
        };
        let clip = self.sync.lock().unwrap().copied(
            &self.me,
            &copy.text,
            image,
            withheld,
            paused(),
            now_ms(),
        );
        let Ok(clip) = clip else { return };
        let bytes = copy.image.map(|(_, bytes)| bytes);
        // Kept here too, so this machine never fetches its own copy back.
        if let (Some(image), Some(bytes), Some(cache)) = (&clip.image, &bytes, &self.cache)
            && let Err(err) = cache.put(&image.hash, bytes)
        {
            eprintln!("tether: could not cache the image copied: {err}");
        }
        let Some(link) = self.link() else {
            return;
        };
        let sending = Arc::clone(&self.sending);
        // On a thread, so the watcher is free for the next copy while a long
        // text or an image crosses.
        thread::spawn(move || {
            let clip = Arc::new(clip);
            let request = || Request::Clipboard {
                clip: Arc::clone(&clip),
            };
            let sent = match (&clip.image, bytes) {
                (Some(image), Some(bytes)) => {
                    let _one = sending.lock().unwrap();
                    send(&link, request, Some((image, &bytes)))
                }
                _ => send(&link, request, None),
            };
            if let Err(reason) = sent {
                eprintln!("tether: the copy did not reach the server: {reason}");
            }
        });
    }

    /// Sends `request`, which names `image`, with the image's `bytes` if
    /// the server does not hold them already, as a screenshot is sent.
    pub fn send_image(
        &self,
        link: &Link,
        request: impl Fn() -> Request,
        image: &Image,
        bytes: &[u8],
    ) -> Result<(), String> {
        let _one = self.sending.lock().unwrap();
        send(link, request, Some((image, bytes)))
    }

    /// A clip from another machine, by way of the server.
    pub fn receive(&self, clip: &Clip) -> Ack {
        let setter = self.setter.lock().unwrap();
        let Some(set) = setter.as_ref() else {
            return Ack::error(format!("the clipboard on {} is off", self.me));
        };
        let text = match clip.text() {
            Ok(text) => text,
            Err(reason) => return Ack::error(reason),
        };
        if !self.sync.lock().unwrap().received(clip, &text, paused()) {
            return Ack::ok();
        }
        let item = Item {
            key: key(&text, clip.image.as_ref()),
            text,
            image: clip.image.clone(),
        };
        match set(Arc::new(item)) {
            Ok(()) => Ack::ok(),
            Err(reason) => Ack::error(reason),
        }
    }

    /// Whether the item with this [`key`] is the one on this machine's
    /// clipboard, as when the watcher sees tether's own item.
    pub fn holds(&self, key: u64) -> bool {
        self.sync.lock().unwrap().holds(key)
    }

    /// The bytes of an image from another machine, being pasted here: from
    /// the cache, else fetched from the server.
    pub fn image(&self, image: &Image) -> Result<Vec<u8>, String> {
        let _one = self.fetching.lock().unwrap();
        if let Some(bytes) = self.cache.as_ref().and_then(|cache| cache.get(&image.hash)) {
            return Ok(bytes);
        }
        let link = self
            .link
            .lock()
            .unwrap()
            .clone()
            .ok_or("not connected to the server, which holds the image")?;
        let ack = answer(
            link.request(Request::Fetch { hash: image.hash }),
            "the server",
        );
        if let Some(reason) = ack.error {
            return Err(reason);
        }
        let bytes = ack.image.ok_or("the server sent no image")?.0;
        if images::hash(&bytes) != image.hash {
            return Err("the server sent another image than the one copied".into());
        }
        if let Some(cache) = &self.cache
            && let Err(err) = cache.put(&image.hash, &bytes)
        {
            eprintln!("tether: could not cache the image pasted: {err}");
        }
        Ok(bytes)
    }
}

/// Sends `request` to the server, and with it the bytes of the `image` it
/// names if the server does not hold them already, so an image sent again
/// crosses once.
fn send(
    link: &Link,
    request: impl Fn() -> Request,
    image: Option<(&Image, &[u8])>,
) -> Result<(), String> {
    let ask = || {
        let ack = answer(link.request(request()), "the server");
        match ack.error {
            Some(reason) => Err(reason),
            None => Ok(ack.missing),
        }
    };
    if !ask()? {
        return Ok(());
    }
    let Some((image, bytes)) = image else {
        return Err("the server asked for an image this request has none of".into());
    };
    let upload = Request::Image {
        hash: image.hash,
        data: Blob(bytes.to_vec()),
    };
    if let Some(reason) = answer(link.request(upload), "the server").error {
        return Err(reason);
    }
    match ask()? {
        false => Ok(()),
        true => Err("the server did not keep the image".into()),
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The flag `tether clipboard pause` leaves: a file whose being there is the
/// whole state, checked at each copy and each arrival, so pausing needs
/// nothing running and no message to `tether connect`. It lives in the
/// runtime directory, so it lasts until resume or the end of the login.
fn pause_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether-clipboard-paused"))
}

fn paused() -> bool {
    pause_path().is_ok_and(|path| path.exists())
}

/// Where the watcher says whether it runs, for `tether clipboard status`.
fn status_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether-clipboard"))
}

/// Records what the watcher is doing, such as "shared through
/// ext-data-control-v1", or why it is off, and says so in the journal when
/// that changes, so a clipboard that is not shared shows there too. A
/// failure to record it costs only `status` its answer.
pub fn write_status(status: &str) {
    static SAID: Mutex<String> = Mutex::new(String::new());
    let mut said = SAID.lock().unwrap();
    if *said != status {
        match status.strip_prefix("off: ") {
            Some(why) => eprintln!("tether: clipboard not shared: {why}"),
            None => eprintln!("tether: clipboard {status}"),
        }
        status.clone_into(&mut said);
    }
    if let Ok(path) = status_path() {
        let _ = std::fs::write(path, status);
    }
}

/// `tether clipboard pause`.
pub fn pause() -> Result<()> {
    let path = pause_path()?;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(&path, "")?;
    println!("clipboard: paused; copies stay on this machine until tether clipboard resume");
    Ok(())
}

/// `tether clipboard resume`.
pub fn resume() -> Result<()> {
    match std::fs::remove_file(pause_path()?) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    println!("clipboard: shared again");
    Ok(())
}

/// `tether clipboard status`.
pub fn status() -> Result<()> {
    println!("{}", status_line());
    Ok(())
}

/// Whether the clipboard is shared, paused, or off and why, as `tether
/// clipboard status` and `tether status` on the laptop say it.
pub fn status_line() -> String {
    if paused() {
        return "clipboard: paused; copies stay on this machine until tether clipboard resume"
            .into();
    }
    let watcher = crate::state::running()
        .then(|| std::fs::read_to_string(status_path().ok()?).ok())
        .flatten();
    match watcher {
        Some(status) => format!("clipboard: {}", status.trim()),
        None => "clipboard: off: tether connect is not running".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000_000;

    #[test]
    fn a_copy_is_sent_with_this_machines_name_and_the_time() {
        let mut sync = Sync::default();
        let clip = sync
            .copied("desktop", b"cargo test", None, None, false, NOW)
            .unwrap();
        assert_eq!((clip.origin.as_str(), clip.stamp), ("desktop", NOW));
        assert_eq!(clip.text().unwrap(), b"cargo test");
    }

    #[test]
    fn a_secret_is_never_sent_and_still_outranks_older_items() {
        let mut sync = Sync::default();
        assert_eq!(
            sync.copied("laptop", b"", None, Some(Kept::Secret), false, NOW),
            Err(Kept::Secret)
        );
        // An item copied elsewhere just before, still on its way, does not
        // replace the password on the clipboard.
        let older = Clip::pack("desktop", NOW - 5, b"ls");
        assert!(!sync.received(&older, b"ls", false));
    }

    #[test]
    fn the_change_tether_causes_by_setting_the_clipboard_is_not_sent_back() {
        let mut sync = Sync::default();
        let clip = Clip::pack("desktop", NOW, b"from the desktop");
        assert!(sync.received(&clip, b"from the desktop", false));
        assert_eq!(
            sync.copied("laptop", b"from the desktop", None, None, false, NOW + 1),
            Err(Kept::Same)
        );
        // Text copied after that is.
        assert!(
            sync.copied("laptop", b"new", None, None, false, NOW + 2)
                .is_ok()
        );
    }

    #[test]
    fn a_clipboard_manager_offering_the_same_copy_again_sends_it_once() {
        let mut sync = Sync::default();
        assert!(
            sync.copied("laptop", b"once", None, None, false, NOW)
                .is_ok()
        );
        assert_eq!(
            sync.copied("laptop", b"once", None, None, false, NOW + 1),
            Err(Kept::Same)
        );
    }

    #[test]
    fn an_item_older_than_the_one_here_is_not_applied() {
        let mut sync = Sync::default();
        sync.copied("laptop", b"mine", None, None, false, NOW)
            .unwrap();
        let older = Clip::pack("desktop", NOW - 1, b"theirs");
        assert!(!sync.received(&older, b"theirs", false));
        let newer = Clip::pack("desktop", NOW + 1, b"theirs");
        assert!(sync.received(&newer, b"theirs", false));
    }

    #[test]
    fn a_copy_made_after_an_item_arrived_beats_it_even_with_a_slow_clock() {
        let mut sync = Sync::default();
        // The desktop's clock is a minute ahead of this one.
        let ahead = Clip::pack("desktop", NOW + 60_000, b"theirs");
        assert!(sync.received(&ahead, b"theirs", false));
        let clip = sync
            .copied("laptop", b"mine", None, None, false, NOW)
            .unwrap();
        assert!(clip.key() > ahead.key());
    }

    #[test]
    fn a_stamp_at_the_clocks_end_does_not_stop_the_next_copy() {
        let mut sync = Sync::default();
        let last = Clip::pack("desktop", u64::MAX, b"theirs");
        assert!(sync.received(&last, b"theirs", false));
        let clip = sync
            .copied("laptop", b"mine", None, None, false, NOW)
            .unwrap();
        assert_eq!(clip.stamp, u64::MAX);
    }

    #[test]
    fn while_paused_copies_stay_here_and_items_from_elsewhere_are_not_applied() {
        let mut sync = Sync::default();
        assert_eq!(
            sync.copied("laptop", b"local", None, None, true, NOW),
            Err(Kept::Paused)
        );
        let from_desktop = Clip::pack("desktop", NOW + 1, b"remote");
        assert!(!sync.received(&from_desktop, b"remote", true));
    }

    fn image(byte: u8) -> Image {
        Image {
            hash: [byte; 32],
            mime: "image/png".into(),
            size: 10,
        }
    }

    #[test]
    fn an_image_put_here_from_elsewhere_is_not_sent_back_but_another_is() {
        let mut sync = Sync::default();
        let clip = Clip {
            image: Some(image(1)),
            ..Clip::pack("desktop", NOW, b"")
        };
        assert!(sync.received(&clip, b"", false));
        // The watcher knows it by its key without reading it.
        assert!(sync.holds(key(b"", Some(&image(1)))));
        assert_eq!(
            sync.copied("laptop", b"", Some(image(1)), None, false, NOW + 1),
            Err(Kept::Same)
        );
        // The same image with text is another item, as is another image.
        let with_text = sync.copied("laptop", b"alt", Some(image(1)), None, false, NOW + 2);
        assert_eq!(with_text.unwrap().image, Some(image(1)));
        assert!(
            sync.copied("laptop", b"alt", Some(image(2)), None, false, NOW + 3)
                .is_ok()
        );
    }

    #[test]
    fn long_text_is_compressed_and_unpacks_to_the_same() {
        let text = "error: could not compile `tether`\n".repeat(100);
        let clip = Clip::pack("desktop", NOW, text.as_bytes());
        assert!(clip.packed);
        assert!(clip.data.len() < text.len() / 10, "{}", clip.data.len());
        assert_eq!(clip.text().unwrap(), text.as_bytes());

        let short = Clip::pack("desktop", NOW, b"ls -la");
        assert!(!short.packed);
        assert_eq!(short.text().unwrap(), b"ls -la");
    }
}
