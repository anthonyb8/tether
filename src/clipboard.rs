//! The shared clipboard: text copied on one connected machine pastes on every
//! other.
//!
//! Each machine's `tether connect` watches its own clipboard (on Linux,
//! [`crate::wayland`]) and sends what is copied to the hub on the server,
//! which keeps the newest item and sends it on to every other machine, each
//! of which puts it on its own clipboard. Nothing runs between copies.
//!
//! Three rules keep that from going wrong:
//!
//! - **Newest wins.** Every item carries its origin and a stamp from a
//!   hybrid logical clock (see [`Clip::stamp`]); the hub and each machine
//!   take an item only when it is newer than the one they hold.
//! - **No echo.** Putting an item on the clipboard is itself a change the
//!   watcher sees. A machine remembers the hash of the item it holds, and a
//!   change to the same text is not a new copy, which also covers a clipboard
//!   manager such as Klipper offering the same text again.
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
use crate::link::Link;
use crate::protocol::{Ack, Clip, Request};

/// Text longer than this is compressed: shorter, and the frame header and a
/// zstd frame's own cost leave too little to gain.
const PACK_OVER: usize = 1024;
/// The most text a clip unpacks to: what a link message can carry at all, so
/// a small packed clip cannot unpack to fill the memory.
const MAX_TEXT: usize = 64 * 1024 * 1024;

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
}

impl Sync {
    /// A change on this machine's clipboard to `text`, at `now_ms`: the clip
    /// to send, or why it stays here. A secret's text is never read, so it
    /// comes as empty.
    pub fn copied(
        &mut self,
        me: &str,
        text: &[u8],
        secret: bool,
        paused: bool,
        now_ms: u64,
    ) -> Result<Clip, Kept> {
        let hash = (!secret).then(|| hash(text));
        if !secret {
            if text.is_empty() {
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
        if secret {
            return Err(Kept::Secret);
        }
        if paused {
            return Err(Kept::Paused);
        }
        Ok(Clip::pack(me, stamp, text))
    }

    /// A clip from another machine, unpacked to `text`: whether to put it on
    /// this machine's clipboard. An item older than the one there is not,
    /// for the newer one is already on its way to every machine.
    pub fn received(&mut self, clip: &Clip, text: &[u8], paused: bool) -> bool {
        self.clock = self.clock.max(clip.stamp);
        if paused {
            return false;
        }
        let key = (clip.stamp, clip.origin.as_str());
        if self
            .current
            .as_ref()
            .is_some_and(|(stamp, origin)| (*stamp, origin.as_str()) >= key)
        {
            return false;
        }
        self.current = Some((clip.stamp, clip.origin.clone()));
        self.hash = Some(hash(text));
        true
    }
}

/// A hash to recognise text this process has already handled. Only ever
/// compared within the process, so std's SipHash, fast on text and needing
/// no dependency, will do; a cryptographic hash buys nothing here.
fn hash(text: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    hasher.write(text);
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

/// Puts text on this machine's clipboard.
pub type Setter = Box<dyn Fn(Arc<[u8]>) -> Result<(), String> + Send + std::marker::Sync>;

/// This machine's clipboard as `tether connect` shares it: the rules, the
/// link to the server while there is one, and the way to set the clipboard
/// while a watcher runs.
pub struct Clipboard {
    me: String,
    sync: Mutex<Sync>,
    link: Mutex<Option<Arc<Link>>>,
    setter: Mutex<Option<Setter>>,
}

impl Clipboard {
    /// Starts watching this machine's clipboard, where tether can.
    pub fn start(me: String) -> Arc<Clipboard> {
        let clipboard = Arc::new(Clipboard {
            me,
            sync: Mutex::default(),
            link: Mutex::default(),
            setter: Mutex::default(),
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

    /// How to set the clipboard, while a watcher runs.
    pub fn watching(&self, setter: Option<Setter>) {
        *self.setter.lock().unwrap() = setter;
    }

    /// Something was copied on this machine. Sends it to the server unless
    /// it is to stay here; a copy made while not connected stays here too.
    pub fn copied(&self, text: &[u8], secret: bool) {
        let clip = self
            .sync
            .lock()
            .unwrap()
            .copied(&self.me, text, secret, paused(), now_ms());
        let Ok(clip) = clip else { return };
        let Some(link) = self.link.lock().unwrap().clone() else {
            return;
        };
        // On a thread, so the watcher is free for the next copy while a long
        // text crosses.
        thread::spawn(move || {
            let ack = crate::hub::answer(link.request(Request::Clipboard { clip }), "the server");
            if let Some(reason) = ack.error {
                eprintln!("tether: the copy did not reach the server: {reason}");
            }
        });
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
        match set(text.into()) {
            Ok(()) => Ack::ok(),
            Err(reason) => Ack::error(reason),
        }
    }
}

fn now_ms() -> u64 {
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
/// ext-data-control-v1", or why it is off. A failure costs only `status`
/// its answer.
pub fn write_status(status: &str) {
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
    if paused() {
        println!("clipboard: paused; copies stay on this machine until tether clipboard resume");
        return Ok(());
    }
    let watcher = crate::state::running()
        .then(|| std::fs::read_to_string(status_path().ok()?).ok())
        .flatten();
    match watcher {
        Some(status) => println!("clipboard: {}", status.trim()),
        None => println!("clipboard: off: tether connect is not running"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000_000;

    #[test]
    fn a_copy_is_sent_with_this_machines_name_and_the_time() {
        let mut sync = Sync::default();
        let clip = sync
            .copied("desktop", b"cargo test", false, false, NOW)
            .unwrap();
        assert_eq!((clip.origin.as_str(), clip.stamp), ("desktop", NOW));
        assert_eq!(clip.text().unwrap(), b"cargo test");
    }

    #[test]
    fn a_secret_is_never_sent_and_still_outranks_older_items() {
        let mut sync = Sync::default();
        assert_eq!(
            sync.copied("laptop", b"", true, false, NOW),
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
            sync.copied("laptop", b"from the desktop", false, false, NOW + 1),
            Err(Kept::Same)
        );
        // Text copied after that is.
        assert!(sync.copied("laptop", b"new", false, false, NOW + 2).is_ok());
    }

    #[test]
    fn a_clipboard_manager_offering_the_same_copy_again_sends_it_once() {
        let mut sync = Sync::default();
        assert!(sync.copied("laptop", b"once", false, false, NOW).is_ok());
        assert_eq!(
            sync.copied("laptop", b"once", false, false, NOW + 1),
            Err(Kept::Same)
        );
    }

    #[test]
    fn an_item_older_than_the_one_here_is_not_applied() {
        let mut sync = Sync::default();
        sync.copied("laptop", b"mine", false, false, NOW).unwrap();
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
        let clip = sync.copied("laptop", b"mine", false, false, NOW).unwrap();
        assert!(clip.key() > ahead.key());
    }

    #[test]
    fn a_stamp_at_the_clocks_end_does_not_stop_the_next_copy() {
        let mut sync = Sync::default();
        let last = Clip::pack("desktop", u64::MAX, b"theirs");
        assert!(sync.received(&last, b"theirs", false));
        let clip = sync.copied("laptop", b"mine", false, false, NOW).unwrap();
        assert_eq!(clip.stamp, u64::MAX);
    }

    #[test]
    fn while_paused_copies_stay_here_and_items_from_elsewhere_are_not_applied() {
        let mut sync = Sync::default();
        assert_eq!(
            sync.copied("laptop", b"local", false, true, NOW),
            Err(Kept::Paused)
        );
        let from_desktop = Clip::pack("desktop", NOW + 1, b"remote");
        assert!(!sync.received(&from_desktop, b"remote", true));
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
