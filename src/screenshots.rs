//! Screenshots: each one saved on a connected machine goes to the server as
//! soon as it is written, where it is kept in `~/Screenshots` and put on the
//! shared clipboard.
//!
//! `tether connect` on each Linux machine watches its screenshot folder with
//! inotify, and sends each image once whoever wrote it has closed it, so a
//! half-written file never crosses, and once only, however it was written.
//! Its bytes go as a clipboard image's do
//! ([`crate::clipboard`]): by hash, and only when the hub does not hold them
//! already, so a screenshot Spectacle both saves and copies crosses once.
//!
//! The hub saves it as `~/Screenshots/<time>-<machine>.<ext>`, points
//! `latest.<ext>` at it, and drops tether's screenshots older than
//! [`KEEP`] as each new one arrives, so nothing runs between screenshots.
//! The laptop then puts it on the shared clipboard, unless the clipboard is
//! paused there: a screenshot is a file the user chose to take, so it is
//! still saved on the server, but what is pasted stays as the user left it.

use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};

/// How long the server keeps a screenshot.
const KEEP: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The image types a screenshot is taken in, by the bytes each starts with,
/// and the extension the server saves each with.
const TYPES: [(&str, &str); 3] = [
    ("image/png", "png"),
    ("image/jpeg", "jpg"),
    ("image/webp", "webp"),
];

/// The type of an image by its first bytes, `None` for anything else. The
/// bytes decide rather than the name, which a tool writing a file aside
/// before moving it into place may not give an extension.
#[cfg(target_os = "linux")]
fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

/// `~/Screenshots` on the server.
pub fn saved_in() -> Result<PathBuf> {
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join("Screenshots"))
}

/// Saves `bytes`, a screenshot of type `mime` taken on `machine`, in `dir`
/// as the newest, and drops those older than [`KEEP`]. Returns its path.
pub fn save(
    dir: &Path,
    machine: &str,
    mime: &str,
    bytes: &[u8],
    now: SystemTime,
) -> Result<PathBuf, String> {
    let ext = TYPES
        .iter()
        .find(|(known, _)| *known == mime)
        .map(|(_, ext)| *ext)
        .ok_or_else(|| format!("{mime} is not a screenshot's type"))?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|err| format!("could not create {}: {err}", dir.display()))?;
    // Only a host name's characters, so the name cannot reach outside `dir`.
    let machine: String = machine
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .collect();
    let stem = format!("{}-{machine}", local_time(now));

    // Written aside and linked into place, so a reader never sees half a
    // screenshot, and one taken in the same second never replaces another.
    // Created new, so a name already there, even a link, is never written
    // through, and removed if the write fails, so a full disk leaves no
    // half a screenshot behind that nothing would prune.
    let tmp = aside(dir);
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .and_then(|mut file| {
            file.write_all(bytes).inspect_err(|_| {
                let _ = fs::remove_file(&tmp);
            })
        })
        .map_err(|err| format!("could not write {}: {err}", tmp.display()))?;
    let mut name = format!("{stem}.{ext}");
    let mut taken = 1;
    let linked = loop {
        match fs::hard_link(&tmp, dir.join(&name)) {
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && taken < 100 => {
                taken += 1;
                name = format!("{stem}-{taken}.{ext}");
            }
            result => break result,
        }
    };
    let _ = fs::remove_file(&tmp);
    let path = dir.join(&name);
    linked.map_err(|err| format!("could not write {}: {err}", path.display()))?;

    // A link moved over the last, so `latest` always names a whole
    // screenshot. Named for its type, so a reader that goes by the
    // extension reads it right, and the others removed, so no `latest` is
    // left behind naming an older one.
    let latest = format!("latest.{ext}");
    let link = aside(dir);
    symlink(&name, &link)
        .and_then(|()| fs::rename(&link, dir.join(&latest)))
        .map_err(|err| {
            let _ = fs::remove_file(&link);
            format!("could not point {latest} at {name}: {err}")
        })?;
    // Only a link, as tether makes, so a file the user named so stays.
    for (_, other) in TYPES {
        let other = dir.join(format!("latest.{other}"));
        if other.is_symlink() && !other.ends_with(&latest) {
            let _ = fs::remove_file(other);
        }
    }
    prune(dir, now);
    Ok(path)
}

/// A name in `dir` for a file being written, hidden and unique.
fn aside(dir: &Path) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    dir.join(format!(
        ".tether.{}.{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ))
}

/// Removes tether's screenshots in `dir` last written over [`KEEP`] before
/// `now`. Only files named as tether names them, so nothing else kept in
/// the folder is ever removed.
fn prune(dir: &Path, now: SystemTime) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if !ours(&entry.file_name().to_string_lossy()) {
            continue;
        }
        // Not following a link, which tether never names this way.
        let old = entry
            .metadata()
            .ok()
            .filter(fs::Metadata::is_file)
            .and_then(|meta| meta.modified().ok())
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age > KEEP);
        if old {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Whether `name` is as [`save`] names a screenshot:
/// `2026-12-11_14-03-27-<machine>.<ext>`.
fn ours(name: &str) -> bool {
    let template = b"0000-00-00_00-00-00-";
    let name = name.as_bytes();
    name.len() > template.len()
        && name.iter().zip(template).all(|(c, t)| match t {
            b'0' => c.is_ascii_digit(),
            _ => c == t,
        })
        && TYPES
            .iter()
            .any(|(_, ext)| name.ends_with(format!(".{ext}").as_bytes()))
}

/// `now` in the server's time zone, as `2026-12-11_14-03-27`: sorting by
/// name sorts by time, and it has no character a shell or a file system
/// minds.
fn local_time(now: SystemTime) -> String {
    let secs = now
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs()) as libc::time_t;
    // SAFETY: tm is plain data, for which all zeroes is a valid value.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    // SAFETY: both pointers are valid for the call; localtime_r is the
    // thread-safe form, writing only to tm.
    if unsafe { libc::localtime_r(&secs, &mut tm) }.is_null() {
        return format!("{secs}");
    }
    format!(
        "{:04}-{:02}-{:02}_{:02}-{:02}-{:02}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    )
}

#[cfg(target_os = "linux")]
pub use watch::{folder, watch};

/// The half on each machine, which watches for screenshots: only on Linux,
/// as it needs inotify.
#[cfg(target_os = "linux")]
mod watch {
    use std::collections::VecDeque;
    use std::ffi::{OsStr, OsString};
    use std::fs;
    use std::io::{ErrorKind, Read};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{DirEntryExt, MetadataExt, OpenOptionsExt};
    use std::path::{Component, Path, PathBuf};
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use anyhow::{Context, Result};

    use super::sniff;
    use crate::clipboard::{Clipboard, Copy};
    use crate::images::{self, MAX_IMAGE};
    use crate::inotify::Inotify;
    use crate::protocol::{Image, Request};

    /// The folder screenshots are saved in: `configured`, else Spectacle's,
    /// `Screenshots` in the desktop's pictures folder.
    pub fn folder(configured: Option<PathBuf>) -> Result<PathBuf> {
        if let Some(dir) = configured {
            return Ok(dir);
        }
        let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
        Ok(pictures(&home).join("Screenshots"))
    }

    /// The pictures folder `~/.config/user-dirs.dirs` names, as
    /// `XDG_PICTURES_DIR="$HOME/Bilder"`, else `~/Pictures`.
    fn pictures(home: &Path) -> PathBuf {
        let config = std::env::var_os("XDG_CONFIG_HOME")
            .filter(|dir| !dir.is_empty())
            .map_or_else(|| home.join(".config"), PathBuf::from);
        let named = fs::read_to_string(config.join("user-dirs.dirs"))
            .ok()
            .and_then(|dirs| {
                dirs.lines()
                    .find_map(|line| line.trim().strip_prefix("XDG_PICTURES_DIR="))
                    .map(|value| value.trim_matches('"').to_owned())
            });
        // The file allows only a path under $HOME or an absolute one.
        match named.as_deref() {
            Some(value) if value.starts_with("$HOME/") => home.join(&value["$HOME/".len()..]),
            Some(value) if value.starts_with('/') => PathBuf::from(value),
            _ => home.join("Pictures"),
        }
    }

    /// How long after a file is reported it is looked at: long enough for
    /// a tool that writes a file aside to have moved it into place, so the
    /// name it was written under is gone, and short enough to leave most
    /// of the second a screenshot has to reach the server.
    const SETTLE: Duration = Duration::from_millis(150);

    /// How many of the files last sent are remembered, so each crosses
    /// once however many events name it; only the last few can be named
    /// again, so a `tether connect` running for weeks remembers no more.
    const REMEMBERED: usize = 32;

    /// A file inotify reported finished, by the name it gave, and when.
    struct Found {
        name: OsString,
        at: Instant,
    }

    /// A file as it was when sent: the same file, unchanged, has the same.
    #[derive(PartialEq)]
    struct Sent {
        dev: u64,
        ino: u64,
        size: u64,
        modified: (i64, i64),
    }

    /// Watches `dir` for screenshots for as long as `tether connect` runs,
    /// on threads of its own: one waits on inotify, and one sends what it
    /// finds, in the order they were saved.
    ///
    /// A file is sent once its writer closed it after writing, or it was
    /// moved in whole, as inotify reports, looked at [`SETTLE`] after: a
    /// name gone by then was a file written aside and moved on, which is
    /// sent under its new name, and a file already sent, unchanged, is not
    /// sent again. So each screenshot crosses once, whether its writer
    /// wrote it in place, aside and renamed it, or as Qt's QSaveFile and so
    /// Spectacle do on Linux, unnamed with O_TMPFILE and then linked into
    /// place, whose close inotify names `#<inode>`.
    pub fn watch(clipboard: Arc<Clipboard>, dir: PathBuf) {
        let (found, to_send) = mpsc::channel::<Found>();
        let folder = dir.clone();
        thread::spawn(move || {
            let mut sent = VecDeque::with_capacity(REMEMBERED);
            for Found { name, at } in to_send {
                // One wait for each, from when it was reported, so a burst
                // of them waits once.
                if let Some(wait) = (at + SETTLE).checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
                if let Some(path) = named(&folder, &name) {
                    send(&clipboard, &path, &mut sent);
                }
            }
        });
        thread::spawn(move || {
            loop {
                if let Err(err) = wait_for(&dir) {
                    eprintln!("tether: screenshots will not be sent: {err:#}");
                    return;
                }
                match saved(&dir, &found) {
                    // The folder went; wait for it to come back.
                    Ok(()) => continue,
                    Err(err) => {
                        eprintln!("tether: screenshots will not be sent: {err:#}");
                        return;
                    }
                }
            }
        });
    }

    /// Blocks until `dir` exists, watching the nearest folder above it that
    /// does for the next one down to appear, so a folder made after `tether
    /// connect` started is found without looking again and again.
    fn wait_for(dir: &Path) -> Result<()> {
        loop {
            if dir.is_dir() {
                return Ok(());
            }
            let mut above = dir.to_path_buf();
            let mut next = OsString::new();
            while !above.is_dir() {
                let Some(Component::Normal(name)) = above.components().next_back() else {
                    anyhow::bail!("{} cannot be made", dir.display());
                };
                next = name.to_os_string();
                above.pop();
            }
            let mut inotify = Inotify::new()?;
            let watched = inotify.watch(
                &above,
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF
                    | libc::IN_ONLYDIR,
            );
            match watched {
                // It went between the look and the watch; look again.
                Err(err) if vanished(&err) => continue,
                result => result?,
            }
            // It may have appeared between the look and the watch.
            if above.join(&next).is_dir() {
                continue;
            }
            'events: loop {
                for event in inotify.read()? {
                    if gone(event.mask) || event.name == next {
                        break 'events;
                    }
                }
            }
        }
    }

    /// Whether a watch failed because its folder is not there to watch,
    /// gone or no longer a folder, which waiting for it again mends.
    fn vanished(err: &anyhow::Error) -> bool {
        err.downcast_ref::<std::io::Error>()
            .is_some_and(|err| matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory))
    }

    /// Whether an event says the watched folder itself is gone: deleted,
    /// moved, its file system unmounted, or its watch otherwise removed,
    /// after which the watch reports nothing more.
    fn gone(mask: u32) -> bool {
        mask & (libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_UNMOUNT | libc::IN_IGNORED)
            != 0
    }

    /// Passes each file finished in `dir` to `found` until `dir` goes.
    fn saved(dir: &Path, found: &mpsc::Sender<Found>) -> Result<()> {
        let mut inotify = Inotify::new()?;
        // Closed after writing, or moved in whole, so only a finished file.
        let watched = inotify.watch(
            dir,
            libc::IN_CLOSE_WRITE
                | libc::IN_MOVED_TO
                | libc::IN_DELETE_SELF
                | libc::IN_MOVE_SELF
                | libc::IN_ONLYDIR,
        );
        match watched {
            // It went since it was found; wait for it to come back.
            Err(err) if vanished(&err) => return Ok(()),
            result => result?,
        }
        eprintln!("tether: sending screenshots saved in {}", dir.display());
        loop {
            for event in inotify.read()? {
                if gone(event.mask) {
                    return Ok(());
                }
                if event.mask & libc::IN_Q_OVERFLOW != 0 {
                    eprintln!(
                        "tether: too many changes in {} at once; a screenshot saved just now may not have been sent",
                        dir.display()
                    );
                    continue;
                }
                // A hidden file is one a tool is still writing aside.
                if event.name.is_empty() || event.name.as_bytes().starts_with(b".") {
                    continue;
                }
                let _ = found.send(Found {
                    name: event.name,
                    at: Instant::now(),
                });
            }
        }
    }

    /// The path in `dir` of the file inotify reported as `name`, `None` if
    /// it is no longer there. A file made with O_TMPFILE has no name while
    /// it is written, and inotify names it `#<inode>` even once it is
    /// linked into place, so it is found by its inode.
    fn named(dir: &Path, name: &OsStr) -> Option<PathBuf> {
        let path = dir.join(name);
        if path.symlink_metadata().is_ok() {
            return Some(path);
        }
        let inode: u64 = std::str::from_utf8(name.as_bytes().strip_prefix(b"#")?)
            .ok()?
            .parse()
            .ok()?;
        fs::read_dir(dir)
            .ok()?
            .flatten()
            .find(|entry| entry.ino() == inode)
            .map(|entry| entry.path())
    }

    /// Sends the screenshot at `path` to the server, then puts it on the
    /// shared clipboard, unless it is one of those `sent` last, unchanged.
    /// Anything that is not an image is left alone.
    fn send(clipboard: &Clipboard, path: &Path, sent: &mut VecDeque<Sent>) {
        // Without waiting, so a named pipe, which has no end until someone
        // writes to it, cannot stop the screenshots after it; it, and
        // anything else that is not a file, is then left alone.
        let Ok(file) = fs::File::options()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
        else {
            // Gone already.
            return;
        };
        let Some(meta) = file.metadata().ok().filter(fs::Metadata::is_file) else {
            return;
        };
        let this = Sent {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            modified: (meta.mtime(), meta.mtime_nsec()),
        };
        if sent.contains(&this) {
            return;
        }
        if sent.len() == REMEMBERED {
            sent.pop_front();
        }
        sent.push_back(this);
        let mut bytes = Vec::new();
        if file
            .take(MAX_IMAGE as u64 + 1)
            .read_to_end(&mut bytes)
            .is_err()
        {
            return;
        }
        let Some(mime) = sniff(&bytes) else { return };
        if bytes.len() > MAX_IMAGE {
            eprintln!(
                "tether: the screenshot {} is over {} MiB, too large to share",
                path.display(),
                MAX_IMAGE >> 20
            );
            return;
        }
        let Some(link) = clipboard.link() else {
            eprintln!(
                "tether: not connected, so the screenshot {} stays here",
                path.display()
            );
            return;
        };
        let image = Image {
            hash: images::hash(&bytes),
            mime: mime.to_owned(),
            size: bytes.len() as u64,
        };
        let request = || Request::Screenshot {
            image: image.clone(),
        };
        if let Err(reason) = clipboard.send_image(&link, request, &image, &bytes) {
            eprintln!(
                "tether: the screenshot {} did not reach the server: {reason}",
                path.display()
            );
            return;
        }
        clipboard.copied(Copy {
            image: Some((mime.to_owned(), bytes)),
            ..Copy::default()
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(target_os = "linux")]
    fn only_png_jpeg_and_webp_are_screenshots() {
        assert_eq!(sniff(b"\x89PNG\r\n\x1a\n..."), Some("image/png"));
        assert_eq!(sniff(b"\xff\xd8\xff\xe0..."), Some("image/jpeg"));
        assert_eq!(sniff(b"RIFF\x10\0\0\0WEBPVP8 "), Some("image/webp"));
        assert_eq!(sniff(b"RIFF\x10\0\0\0WAVEfmt "), None);
        assert_eq!(sniff(b"notes, saved as shot.png"), None);
        assert_eq!(sniff(b""), None);
    }

    #[test]
    fn only_names_tether_gives_are_pruned() {
        assert!(ours("2026-12-11_14-03-27-desktop.png"));
        assert!(ours("2026-12-11_14-03-27-desktop-2.jpg"));
        assert!(!ours("latest.png"));
        assert!(!ours("Screenshot_20261211_140327.png"));
        // The user's own, named by a date as tether's are, but not as it does.
        assert!(!ours("2026-12-11 14.03.27 desktop.png"));
        assert!(!ours("YYYY-MM-DD_hh-mm-ss-desktop.png"));
        assert!(!ours("2026-12-11_14-03-27-desktop.txt"));
    }
}
