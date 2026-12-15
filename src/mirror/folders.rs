//! Each mirrored tree's folders outside it on the server, such as its Claude
//! transcripts and its keel run: one inotify watch on each folder inside
//! them, so nothing polls, and one on the folder above each, for it made,
//! removed or moved, as keel moves a run into its archive when it stops.
//! The paths a burst of changes touched, and the files they come to, read
//! to send.
//!
//! A file that only grows, a `.jsonl` transcript or a `.tsv` log, goes as
//! the whole lines added since the laptop's copy, so a transcript of
//! hundreds of MB is never sent again for a reply; any other file goes
//! whole, as keel renames its `status.json` over the old one each time.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};

use super::files::{CEILING, QUIET};
use super::server::Server;
use crate::bench::Charge;
use crate::inotify::{Event, Inotify};

/// The most of a growing file's bytes one change carries, so a transcript's
/// first copy crosses in pieces, each far under the link's largest message.
const CHUNK: u64 = 8 * 1024 * 1024;
/// How far back a folder's first copy reaches: older files cross only once
/// they change, since a pool's tree paths keep every earlier lease's
/// sessions.
pub const FIRST: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// The temporary file keel writes its `status.json` in before renaming it
/// over the old one.
const KEEL_TEMP: &str = ".status.";

/// What a folder inside a mirrored one is watched for: a file written, or
/// appended to without being closed yet, made, removed, or renamed in or
/// out. Never through a link.
const INSIDE: u32 = libc::IN_CLOSE_WRITE
    | libc::IN_MODIFY
    | libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MOVED_TO
    | libc::IN_ONLYDIR
    | libc::IN_DONT_FOLLOW
    | libc::IN_EXCL_UNLINK;
/// What a folder above a mirrored one is watched for: a folder made,
/// removed or renamed in or out.
const ABOVE: u32 = libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MOVED_TO
    | libc::IN_ONLYDIR
    | libc::IN_DONT_FOLLOW;

pub struct Watcher {
    inotify: Inotify,
    watches: Mutex<Watches>,
}

#[derive(Default)]
struct Watches {
    /// Each folder mirrored now, with the tree it is the folder of.
    wanted: BTreeMap<PathBuf, String>,
    /// Those of them there and watched.
    held: BTreeSet<PathBuf>,
    /// Each watched folder inside one: the mirrored folder, and its path in
    /// it, empty for the folder itself.
    inside: HashMap<i32, (PathBuf, PathBuf)>,
    /// The folder above each, or the nearest above it that is there, by
    /// its watch.
    above: HashMap<i32, PathBuf>,
}

/// What one burst of events comes to, for each mirrored folder.
#[derive(Default)]
struct Burst {
    /// The paths written, removed or renamed in each.
    touched: BTreeMap<PathBuf, BTreeSet<PathBuf>>,
    /// Those of them made or renamed in, and so new whatever the laptop
    /// holds at their path.
    fresh: BTreeMap<PathBuf, BTreeSet<PathBuf>>,
    /// Whether to look at the folders again, as one above them changed.
    layout: bool,
    /// Whether to read every folder whole again, as events were dropped.
    relist: bool,
}

impl Burst {
    fn touch(&mut self, folder: &Path, path: PathBuf, fresh: bool) {
        if fresh {
            self.fresh
                .entry(folder.to_path_buf())
                .or_default()
                .insert(path.clone());
        }
        self.touched
            .entry(folder.to_path_buf())
            .or_default()
            .insert(path);
    }
}

impl Watcher {
    /// Starts watching, telling `server` of each burst of changes.
    pub fn start(server: Arc<Server>) -> Result<Arc<Watcher>> {
        let watcher = Arc::new(Watcher {
            inotify: Inotify::new()?,
            watches: Mutex::default(),
        });
        let running = Arc::clone(&watcher);
        thread::spawn(move || {
            if let Err(err) = running.run(&server) {
                eprintln!("tether hub: the mirror stopped watching trees' folders: {err:#}");
            }
        });
        Ok(watcher)
    }

    /// Watches exactly `wanted`, each mirrored folder with its tree. A
    /// folder already there is not sent from here: each laptop's first
    /// copy of it reads it.
    pub fn folders(&self, wanted: BTreeMap<PathBuf, String>) {
        let mut watches = self.watches.lock().unwrap();
        watches.wanted = wanted;
        self.layout(&mut watches, &mut Burst::default(), false);
    }

    fn run(&self, server: &Arc<Server>) -> Result<()> {
        loop {
            let events = self.inotify.read()?;
            let _charge = Charge::start();
            let mut burst = Burst::default();
            self.handle(events, &mut burst);
            let first = Instant::now();
            let mut quiet = first + QUIET;
            loop {
                let left = quiet
                    .min(first + CEILING)
                    .saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                if self.inotify.ready(left)? {
                    self.handle(self.inotify.read()?, &mut burst);
                    quiet = Instant::now() + QUIET;
                }
            }
            let trees = {
                let mut watches = self.watches.lock().unwrap();
                if burst.layout {
                    self.layout(&mut watches, &mut burst, true);
                }
                if burst.relist {
                    let held: Vec<PathBuf> = watches.held.iter().cloned().collect();
                    for folder in held {
                        self.unwatch(&mut watches, &folder, Path::new(""));
                        self.watch(&mut watches, &folder, Path::new(""));
                    }
                }
                watches.wanted.clone()
            };
            if burst.relist {
                for (folder, tree) in &trees {
                    server.relist(tree, folder);
                }
            }
            let fresh = &mut burst.fresh;
            for (folder, touched) in burst.touched {
                if let Some(tree) = trees.get(&folder) {
                    let fresh = fresh.remove(&folder).unwrap_or_default();
                    server.logged(tree, &folder, touched, fresh);
                }
            }
        }
    }

    fn handle(&self, events: Vec<Event>, burst: &mut Burst) {
        let mut watches = self.watches.lock().unwrap();
        for event in events {
            // Events were dropped, so any file may have changed unseen.
            if event.mask & libc::IN_Q_OVERFLOW != 0 {
                burst.relist = true;
                continue;
            }
            if event.mask & libc::IN_IGNORED != 0 {
                watches.inside.remove(&event.wd);
                watches.above.remove(&event.wd);
                continue;
            }
            let folder = event.mask & libc::IN_ISDIR != 0;
            if let Some(dir) = watches.above.get(&event.wd).cloned() {
                let path = dir.join(&event.name);
                if !folder || !watches.wanted.keys().any(|want| want.starts_with(&path)) {
                    continue;
                }
                // A mirrored folder removed or moved away, as keel moves a
                // run into its archive: its watches would name it at its
                // old path, and each file the laptop holds of it goes.
                if watches.held.contains(&path)
                    && event.mask & (libc::IN_DELETE | libc::IN_MOVED_FROM) != 0
                {
                    self.unwatch(&mut watches, &path, Path::new(""));
                    watches.held.remove(&path);
                    burst.touch(&path, PathBuf::new(), false);
                }
                burst.layout = true;
                continue;
            }
            let Some((root, under)) = watches.inside.get(&event.wd).cloned() else {
                continue;
            };
            if event.name.is_empty()
                || event
                    .name
                    .to_str()
                    .is_some_and(|name| name.starts_with(KEEL_TEMP))
            {
                continue;
            }
            let path = under.join(&event.name);
            let made = event.mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0;
            if folder {
                if made {
                    // Watched before it is read, so a file written in it as
                    // it is made is either seen or found by the listing.
                    self.watch(&mut watches, &root, &path);
                } else if event.mask & (libc::IN_DELETE | libc::IN_MOVED_FROM) != 0 {
                    self.unwatch(&mut watches, &root, &path);
                } else {
                    continue;
                }
            }
            burst.touch(&root, path, made);
        }
    }

    /// Watches each wanted folder that is there and not watched yet, and
    /// the folder above each, or the nearest above it that is there, for
    /// it made or moved away. With `live`, a folder that has just appeared
    /// is sent whole.
    fn layout(&self, watches: &mut Watches, burst: &mut Burst, live: bool) {
        let gone: Vec<PathBuf> = watches
            .held
            .iter()
            .filter(|folder| !watches.wanted.contains_key(*folder))
            .cloned()
            .collect();
        for folder in gone {
            self.unwatch(watches, &folder, Path::new(""));
            watches.held.remove(&folder);
        }
        let mut above = BTreeSet::new();
        let wanted: Vec<PathBuf> = watches.wanted.keys().cloned().collect();
        for folder in wanted {
            let mut up = folder.parent();
            while let Some(dir) = up.filter(|dir| !dir.is_dir()) {
                up = dir.parent();
            }
            above.extend(up.map(Path::to_path_buf));
            let there = fs::symlink_metadata(&folder).is_ok_and(|meta| meta.is_dir());
            if there && !watches.held.contains(&folder) {
                self.watch(watches, &folder, Path::new(""));
                watches.held.insert(folder.clone());
                if live {
                    burst.touch(&folder, PathBuf::new(), true);
                }
            }
        }
        let stale: Vec<i32> = watches
            .above
            .iter()
            .filter(|(_, dir)| !above.contains(*dir))
            .map(|(wd, _)| *wd)
            .collect();
        for wd in stale {
            self.inotify.remove(wd);
            watches.above.remove(&wd);
        }
        for dir in above {
            match self.inotify.add(&dir, ABOVE) {
                Ok(wd) => {
                    watches.above.insert(wd, dir);
                }
                Err(err) if super::watch::vanished(&err) => {}
                Err(err) => {
                    eprintln!("tether hub: the mirror cannot see folders made there: {err:#}")
                }
            }
        }
    }

    /// Watches `under`, a folder of the mirrored `root` by its path in it,
    /// and every folder below it, never through a link.
    fn watch(&self, watches: &mut Watches, root: &Path, under: &Path) {
        let mut folders = vec![under.to_path_buf()];
        while let Some(folder) = folders.pop() {
            let dir = root.join(&folder);
            match self.inotify.add(&dir, INSIDE) {
                Ok(wd) => {
                    watches
                        .inside
                        .insert(wd, (root.to_path_buf(), folder.clone()));
                }
                Err(err) if super::watch::vanished(&err) => continue,
                Err(err) => {
                    eprintln!("tether hub: the mirror cannot see files written there: {err:#}");
                    continue;
                }
            }
            for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
                if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                    folders.push(folder.join(entry.file_name()));
                }
            }
        }
    }

    /// Stops watching `under` in `root`, and every folder below it.
    fn unwatch(&self, watches: &mut Watches, root: &Path, under: &Path) {
        watches.inside.retain(|&wd, (r, folder)| {
            let inside = r == root && folder.starts_with(under);
            if inside {
                self.inotify.remove(wd);
            }
            !inside
        });
    }
}

/// Whether the file at `path` only ever grows, a line at a time, so only
/// what is added to it crosses: a transcript, or keel's decisions log.
pub fn grows(path: &str) -> bool {
    path.ends_with(".jsonl") || path.ends_with(".tsv")
}

/// What a burst of changes in a folder comes to, by paths in it.
#[derive(Debug, Default)]
pub struct Plan {
    pub removed: Vec<String>,
    /// The smallest first, so a large transcript read slowly holds up none
    /// of the small files written with it.
    pub files: Vec<Found>,
}

#[derive(Debug)]
pub struct Found {
    pub path: String,
    pub size: u64,
    /// Made or renamed in since it was last sent, so whatever the laptop
    /// holds at its path is not the start of it.
    pub fresh: bool,
}

/// The files `touched` come to in `folder`: each file under them that is
/// there, and when one is gone, it and every file under it the laptop was
/// sent, which `sent` lists by the path it is given. A file under a folder
/// in `fresh` is fresh; one found under a folder is left out when it was
/// last written before `since`.
pub fn plan(
    folder: &Path,
    touched: &BTreeSet<PathBuf>,
    fresh: &BTreeSet<PathBuf>,
    since: Option<SystemTime>,
    sent: &dyn Fn(&str) -> Vec<String>,
) -> Plan {
    let mut plan = Plan::default();
    let mut found = BTreeMap::new();
    for path in touched {
        let Some(rel) = path.to_str() else {
            continue;
        };
        let meta = match fs::symlink_metadata(folder.join(path)) {
            Ok(meta) => meta,
            Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                if !rel.is_empty() {
                    plan.removed.push(rel.to_owned());
                }
                plan.removed
                    .extend(sent(rel).into_iter().filter(|gone| gone != rel));
                continue;
            }
            Err(_) => continue,
        };
        if meta.is_file() {
            found.insert(rel.to_owned(), meta.len());
            continue;
        }
        if !meta.is_dir() {
            continue;
        }
        // Every file below it, never through a link.
        let mut folders = vec![path.clone()];
        while let Some(dir) = folders.pop() {
            for entry in fs::read_dir(folder.join(&dir))
                .into_iter()
                .flatten()
                .flatten()
            {
                let child = dir.join(entry.file_name());
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.is_dir() {
                    folders.push(child);
                } else if meta.is_file()
                    && since.is_none_or(|since| meta.modified().is_ok_and(|at| at >= since))
                    && let Some(rel) = child.to_str()
                    && !rel
                        .rsplit('/')
                        .next()
                        .is_some_and(|name| name.starts_with(KEEL_TEMP))
                {
                    found.insert(rel.to_owned(), meta.len());
                }
            }
        }
    }
    plan.removed.sort();
    plan.removed.dedup();
    plan.files = found
        .into_iter()
        .map(|(path, size)| Found {
            fresh: fresh.iter().any(|made| Path::new(&path).starts_with(made)),
            path,
            size,
        })
        .collect();
    plan.files.sort_by_key(|found| found.size);
    plan
}

/// The length of the file at `path` up to the end of its last whole line,
/// so a line still being written is left for the next send; `None` when it
/// is gone.
pub fn whole_lines(path: &Path) -> Result<Option<u64>> {
    let mut file = match fs::File::open(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        result => result.with_context(|| format!("could not open {}", path.display()))?,
    };
    let mut end = file.metadata()?.len();
    let mut buf = vec![0; 64 * 1024];
    while end > 0 {
        let start = end.saturating_sub(buf.len() as u64);
        let part = &mut buf[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(part)
            .with_context(|| format!("could not read {}", path.display()))?;
        if let Some(at) = part.iter().rposition(|&b| b == b'\n') {
            return Ok(Some(start + at as u64 + 1));
        }
        end = start;
    }
    Ok(Some(0))
}

/// The bytes of the file at `path` from `from`, up to `to` and at most
/// [`CHUNK`] of them, ending at a line's end where one falls inside, so a
/// copy is whole lines between pieces too. `None` when it is gone.
pub fn piece(path: &Path, from: u64, to: u64) -> Result<Option<Vec<u8>>> {
    let mut file = match fs::File::open(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        result => result.with_context(|| format!("could not open {}", path.display()))?,
    };
    file.seek(SeekFrom::Start(from))?;
    let mut bytes = Vec::new();
    file.take(to.saturating_sub(from).min(CHUNK))
        .read_to_end(&mut bytes)
        .with_context(|| format!("could not read {}", path.display()))?;
    if from + (bytes.len() as u64) < to
        && let Some(at) = bytes.iter().rposition(|&b| b == b'\n')
    {
        bytes.truncate(at + 1);
    }
    Ok(Some(bytes))
}

/// `bytes`, compressed as every file's are.
pub fn pack(bytes: &[u8]) -> io::Result<Vec<u8>> {
    super::files::pack(bytes)?
        .map(|(data, _)| data)
        .ok_or_else(|| io::Error::other("a piece passed the cap on a compressed file"))
}

#[cfg(test)]
mod tests {
    use super::whole_lines;

    #[test]
    fn a_transcript_counts_up_to_its_last_whole_line_however_long_the_line_being_written() {
        let dir = std::env::temp_dir().join(format!("tether-whole-lines-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s.jsonl");
        // A tool result still being written can run far past one read.
        let half = "x".repeat(200 * 1024);
        for (text, end) in [
            (String::new(), 0),
            ("{}\n{}\n".to_owned(), 6),
            (format!("{{}}\n{half}"), 3),
            (half.clone(), 0),
        ] {
            std::fs::write(&path, &text).unwrap();
            assert_eq!(whole_lines(&path).unwrap(), Some(end), "{}", text.len());
        }
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(whole_lines(&path).unwrap(), None);
    }
}
