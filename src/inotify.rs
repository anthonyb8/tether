//! Linux's inotify, through libc: a thread that waits on it sleeps in the
//! kernel until a file it watches changes, so nothing polls.

use std::ffi::{CString, OsStr, OsString};
use std::fs::File;
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};

/// The size of an event before its name.
const HEAD: usize = std::mem::size_of::<libc::inotify_event>();

pub struct Inotify(File);

/// One change in a watched directory.
pub struct Event {
    /// The watch it came from, as [`Inotify::add`] returned it.
    pub wd: i32,
    pub mask: u32,
    /// The name of the file in the directory, empty for the directory itself.
    pub name: OsString,
}

impl Inotify {
    pub fn new() -> Result<Inotify> {
        // SAFETY: inotify_init1 takes only flags; a descriptor it returns is
        // owned here alone.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error()).context("could not start inotify");
        }
        // SAFETY: fd was just opened and is owned by nothing else.
        Ok(Inotify(File::from(unsafe { OwnedFd::from_raw_fd(fd) })))
    }

    /// Watches `path` for the events in `mask`.
    pub fn watch(&self, path: &Path, mask: u32) -> Result<()> {
        self.add(path, mask).map(drop)
    }

    /// Watches `path` for the events in `mask`, and returns the watch, which
    /// names it in each [`Event`].
    pub fn add(&self, path: &Path, mask: u32) -> Result<i32> {
        let c_path = CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: c_path is NUL-terminated and outlives the call.
        let watch = unsafe { libc::inotify_add_watch(self.0.as_raw_fd(), c_path.as_ptr(), mask) };
        if watch < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("could not watch {}", path.display()));
        }
        Ok(watch)
    }

    /// Stops the watch `wd`, which ends with an `IN_IGNORED` event for it.
    pub fn remove(&self, wd: i32) {
        // SAFETY: inotify_rm_watch takes plain integers; a watch already
        // gone fails with EINVAL, which is fine.
        unsafe { libc::inotify_rm_watch(self.0.as_raw_fd(), wd) };
    }

    /// Waits up to `timeout` for events, and says whether there are any.
    pub fn ready(&self, timeout: Duration) -> Result<bool> {
        let mut poll = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(timeout.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: poll reads and writes the one pollfd it is given.
        let ready = unsafe { libc::poll(&mut poll, 1, ms) };
        match ready {
            n if n > 0 => Ok(true),
            0 => Ok(false),
            _ => {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    return Ok(false);
                }
                Err(err).context("could not wait on inotify")
            }
        }
    }

    /// Blocks until there are events, and returns them. Takes `&self`, so
    /// one thread can add watches while another reads.
    pub fn read(&self) -> Result<Vec<Event>> {
        let mut buf = [0u8; 4096];
        let len = (&self.0).read(&mut buf).context("could not read inotify")?;
        let mut events = Vec::new();
        let mut at = 0;
        while at + HEAD <= len {
            // SAFETY: the kernel writes whole events, each a header followed
            // by `len` bytes of NUL-padded name; the read is unaligned, as
            // the buffer has no alignment of its own.
            let event: libc::inotify_event =
                unsafe { std::ptr::read_unaligned(buf[at..].as_ptr().cast()) };
            let name = &buf[at + HEAD..at + HEAD + event.len as usize];
            let name = OsStr::from_bytes(name.split(|&b| b == 0).next().unwrap_or_default());
            events.push(Event {
                wd: event.wd,
                mask: event.mask,
                name: name.to_os_string(),
            });
            at += HEAD + event.len as usize;
        }
        Ok(events)
    }
}

/// Blocks until a file whose name `wanted` accepts is created in `dir`, or
/// moved there, or `there` finds it already is, waking on nothing else, so
/// waiting for a socket costs nothing. It may return early, as for a name
/// the next server reuses; the caller tries again.
pub fn wait_for(
    dir: &Path,
    wanted: impl Fn(&OsStr) -> bool,
    there: impl Fn() -> bool,
) -> Result<()> {
    let inotify = Inotify::new()?;
    inotify.watch(dir, libc::IN_CREATE | libc::IN_MOVED_TO)?;
    // It may have appeared between the caller's try and the watch.
    if there() {
        return Ok(());
    }
    loop {
        if inotify.read()?.iter().any(|event| wanted(&event.name)) {
            return Ok(());
        }
    }
}
