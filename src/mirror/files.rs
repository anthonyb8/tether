//! The working files of each mirrored tree on the server: one inotify watch
//! on each of its folders that git does not ignore, so nothing polls, and
//! the files a burst of saves touched, read and compressed to send.
//!
//! Only live changes are seen: a file already saved when its folder is
//! first watched goes with a laptop's catch-up ([`catch_up`]). When inotify
//! drops events, or a `.gitignore` changes which folders count, the tree is
//! watched afresh and marked stale until its next one, which follows at
//! once.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use super::server::Server;
use super::{check, git, run};
use crate::bench::Charge;
use crate::inotify::{Event, Inotify};
use crate::protocol::{Blob, Change, Hash, Held, Kind};

/// How long the files stay quiet before a burst of saves is sent, so an
/// editor's write-then-rename, or a formatter's pass over a folder, goes as
/// one.
pub(super) const QUIET: Duration = Duration::from_millis(200);
/// The longest a burst waits, so a build that never stops writing still
/// sends each second, well inside the 2 s a save has to reach the laptop.
pub(super) const CEILING: Duration = Duration::from_secs(1);
/// The most a file may be once compressed: larger ones are left behind and
/// named in `tether mirror status`.
pub const MAX_FILE: usize = 32 * 1024 * 1024;
/// The most paths one `git ls-files` is given, far under the kernel's
/// limit on a command line.
const PATHSPECS: usize = 500;

/// What a tree's folders are watched for: a file written and closed,
/// created, removed, renamed in or out, or its mode changed. Never through
/// a link, nor for a file still open elsewhere after it is removed.
const MASK: u32 = libc::IN_CLOSE_WRITE
    | libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MOVED_TO
    | libc::IN_ATTRIB
    | libc::IN_ONLYDIR
    | libc::IN_DONT_FOLLOW
    | libc::IN_EXCL_UNLINK;

pub struct Watcher {
    inotify: Inotify,
    watches: Mutex<Watches>,
}

#[derive(Default)]
struct Watches {
    /// Each watched folder, by its watch: its tree, and its path in the
    /// tree, empty for the tree's own folder.
    folders: HashMap<i32, (PathBuf, PathBuf)>,
    trees: BTreeSet<PathBuf>,
}

/// What one burst of events comes to.
#[derive(Default)]
struct Burst {
    /// The paths saved, removed or renamed in each tree.
    touched: BTreeMap<PathBuf, BTreeSet<PathBuf>>,
    /// The trees to watch afresh and mark stale.
    relist: BTreeSet<PathBuf>,
}

impl Watcher {
    /// Starts watching, telling `server` of each burst of saves.
    pub fn start(server: Arc<Server>) -> Result<Arc<Watcher>> {
        let watcher = Arc::new(Watcher {
            inotify: Inotify::new()?,
            watches: Mutex::default(),
        });
        let running = Arc::clone(&watcher);
        thread::spawn(move || {
            if let Err(err) = running.run(&server) {
                eprintln!("tether hub: the mirror stopped watching files: {err:#}");
            }
        });
        Ok(watcher)
    }

    /// Watches the files of exactly `wanted`, the trees mirrored now.
    pub fn trees(&self, wanted: &BTreeSet<PathBuf>) {
        let mut watches = self.watches.lock().unwrap();
        let gone: Vec<PathBuf> = watches.trees.difference(wanted).cloned().collect();
        for tree in gone {
            self.unwatch(&mut watches, &tree, Path::new(""));
            watches.trees.remove(&tree);
        }
        let new: Vec<PathBuf> = wanted.difference(&watches.trees).cloned().collect();
        for tree in new {
            self.watch(&mut watches, &tree, Path::new(""));
            watches.trees.insert(tree);
        }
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
            for tree in &burst.relist {
                let mut watches = self.watches.lock().unwrap();
                if watches.trees.contains(tree) {
                    self.unwatch(&mut watches, tree, Path::new(""));
                    self.watch(&mut watches, tree, Path::new(""));
                    drop(watches);
                    server.stale(tree);
                }
            }
            for (tree, paths) in burst.touched {
                server.saved(&tree, paths);
            }
        }
    }

    fn handle(&self, events: Vec<Event>, burst: &mut Burst) {
        let mut watches = self.watches.lock().unwrap();
        for event in events {
            // Events were dropped, so any file in any tree may have changed
            // unseen.
            if event.mask & libc::IN_Q_OVERFLOW != 0 {
                burst.relist.extend(watches.trees.iter().cloned());
                continue;
            }
            if event.mask & libc::IN_IGNORED != 0 {
                watches.folders.remove(&event.wd);
                continue;
            }
            let Some((tree, folder)) = watches.folders.get(&event.wd).cloned() else {
                continue;
            };
            // The tree's `.git` file, or a repository's of its own inside it.
            if event.name.is_empty() || event.name == ".git" {
                continue;
            }
            let path = folder.join(&event.name);
            if event.name == ".gitignore" {
                burst.relist.insert(tree.clone());
            }
            if event.mask & libc::IN_ISDIR != 0 {
                if event.mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0 {
                    // Watched before it is read, so a file saved in it as
                    // it is made is either seen by the watch or found by
                    // the listing, which sends everything under it.
                    self.watch(&mut watches, &tree, &path);
                } else if event.mask & (libc::IN_DELETE | libc::IN_MOVED_FROM) != 0 {
                    // A folder moved away keeps its watches, which would
                    // name it at its old path.
                    self.unwatch(&mut watches, &tree, &path);
                } else {
                    continue;
                }
            }
            burst.touched.entry(tree).or_default().insert(path);
        }
    }

    /// Watches `under`, a folder of `tree` by its path in it, and every
    /// folder below it, leaving out what git ignores, `.git`, and any
    /// repository of its own.
    fn watch(&self, watches: &mut Watches, tree: &Path, under: &Path) {
        let ignored = match ignored(tree, under) {
            Ok(ignored) => ignored,
            Err(err) => {
                eprintln!(
                    "tether hub: the mirror cannot tell which folders {} ignores: {err:#}",
                    tree.display()
                );
                return;
            }
        };
        let own = |path: &Path| fs::symlink_metadata(path.join(".git")).is_ok();
        if !under.as_os_str().is_empty() && (ignored.contains(under) || own(&tree.join(under))) {
            return;
        }
        let mut folders = vec![under.to_path_buf()];
        while let Some(folder) = folders.pop() {
            let dir = tree.join(&folder);
            match self.inotify.add(&dir, MASK) {
                Ok(wd) => {
                    watches
                        .folders
                        .insert(wd, (tree.to_path_buf(), folder.clone()));
                }
                // Gone since, which the watch above it has seen.
                Err(err) if super::watch::vanished(&err) => continue,
                Err(err) => {
                    eprintln!("tether hub: the mirror cannot see files saved there: {err:#}");
                    continue;
                }
            }
            for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
                // A link is not followed, so its target is never watched.
                if !entry.file_type().is_ok_and(|kind| kind.is_dir()) || entry.file_name() == ".git"
                {
                    continue;
                }
                let child = folder.join(entry.file_name());
                if !ignored.contains(&child) && !own(&entry.path()) {
                    folders.push(child);
                }
            }
        }
    }

    /// Stops watching `under` in `tree`, and every folder below it.
    fn unwatch(&self, watches: &mut Watches, tree: &Path, under: &Path) {
        watches.folders.retain(|&wd, (t, folder)| {
            let inside = t == tree && folder.starts_with(under);
            if inside {
                self.inotify.remove(wd);
            }
            !inside
        });
    }
}

/// The folders under `under` in `tree` that git ignores, by their paths in
/// the tree, and those of its untracked files, which do no harm here.
fn ignored(tree: &Path, under: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut cmd = git();
    cmd.arg("--literal-pathspecs").arg("-C").arg(tree).args([
        "ls-files",
        "-z",
        "--others",
        "--ignored",
        "--exclude-standard",
        "--directory",
    ]);
    if !under.as_os_str().is_empty() {
        cmd.arg("--").arg(under);
    }
    let out = cmd.output().context("could not run git")?;
    check(&cmd, &out)?;
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter_map(|entry| entry.strip_suffix(b"/"))
        .map(|entry| PathBuf::from(std::ffi::OsStr::from_bytes(entry)))
        .collect())
}

/// What a burst of saves in a tree comes to, by paths in the tree.
#[derive(Debug, Default)]
pub struct Plan {
    pub removed: Vec<String>,
    /// With each one's size, the smallest first, so a large file read
    /// slowly holds up none of the small ones saved with it.
    pub saved: Vec<(String, u64)>,
}

/// The files `touched`, as the watch saw them, come to: each under them
/// that git tracks or that is untracked and not ignored, sent when it is
/// there and removed when it is not; and, under each one gone, every file
/// the laptop was sent, which `sent` lists by the path it is given.
pub fn plan(
    tree: &Path,
    touched: &BTreeSet<PathBuf>,
    sent: &dyn Fn(&str) -> Vec<String>,
) -> Result<Plan> {
    let mut listed = BTreeSet::new();
    let paths: Vec<&Path> = touched.iter().map(PathBuf::as_path).collect();
    for chunk in paths.chunks(PATHSPECS) {
        let mut cmd = git();
        cmd.arg("--literal-pathspecs")
            .arg("-C")
            .arg(tree)
            .args([
                "ls-files",
                "-z",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
            ])
            .args(chunk);
        let out = cmd.output().context("could not run git")?;
        check(&cmd, &out)?;
        for entry in out.stdout.split(|&b| b == 0) {
            // A name the link cannot carry is left behind; a trailing `/`
            // is a repository of its own.
            match std::str::from_utf8(entry) {
                Ok(path) if !path.is_empty() && !path.ends_with('/') => {
                    listed.insert(path.to_owned());
                }
                _ => {}
            }
        }
    }
    let mut plan = Plan::default();
    for path in &listed {
        match fs::symlink_metadata(tree.join(path)) {
            // A submodule's folder, which is not this tree's to send.
            Ok(meta) if meta.is_dir() => {}
            Ok(meta) => plan.saved.push((path.clone(), meta.len())),
            Err(err) if gone(&err) => plan.removed.push(path.clone()),
            Err(_) => {}
        }
    }
    plan.saved.sort_by_key(|(_, size)| *size);
    for path in touched.iter().filter_map(|path| path.to_str()) {
        if fs::symlink_metadata(tree.join(path)).is_err_and(|err| gone(&err)) {
            plan.removed
                .extend(sent(path).into_iter().filter(|path| !listed.contains(path)));
        }
    }
    Ok(plan)
}

/// What the laptop's copy of `tree` lacks, given `holds`, each file it holds
/// outside its HEAD, `head`: each file outside the server's HEAD the copy
/// does not hold as it is, each the copy holds otherwise that the server
/// holds as HEAD has it, and each the copy holds that the server has not,
/// or ignores, removed. `None` when the copy's HEAD is not the server's, as
/// the files outside each would count from different commits.
pub fn catch_up(
    tree: &Path,
    head: &str,
    holds: &BTreeMap<String, Option<Held>>,
) -> Result<Option<Plan>> {
    let mut cmd = git();
    cmd.arg("-C")
        .arg(tree)
        .args(["rev-parse", "--verify", "--quiet", "HEAD"]);
    if run(&mut cmd)?.trim_end() != head {
        return Ok(None);
    }
    let outside: BTreeSet<String> = super::outside(tree, false)?.into_iter().collect();
    let others: Vec<&str> = holds
        .keys()
        .map(String::as_str)
        .filter(|path| !outside.contains(*path))
        .collect();
    // Of the files the copy changed, those the server holds as HEAD has
    // them; the rest it ignores or has not.
    let tracked = tracked(tree, &others)?;
    let paths: BTreeSet<&str> = outside
        .iter()
        .chain(holds.keys())
        .map(String::as_str)
        .collect();
    let mut plan = Plan::default();
    for path in paths {
        let full = tree.join(path);
        let here = match fs::symlink_metadata(&full) {
            // A submodule's folder, which is not this tree's to send.
            Ok(meta) if meta.is_dir() => continue,
            Ok(meta) if outside.contains(path) || tracked.contains(path) => Some(meta.len()),
            Ok(_) => None,
            Err(err) if gone(&err) => None,
            Err(_) => continue,
        };
        match (here, holds.get(path)) {
            (Some(size), Some(Some(theirs))) => {
                if super::held(&full).ok().flatten() != Some(*theirs) {
                    plan.saved.push((path.to_owned(), size));
                }
            }
            (Some(size), _) => plan.saved.push((path.to_owned(), size)),
            // Removed on both.
            (None, Some(None)) => {}
            (None, _) => plan.removed.push(path.to_owned()),
        }
    }
    plan.saved.sort_by_key(|(_, size)| *size);
    Ok(Some(plan))
}

/// Those of `paths` that git tracks in `tree`.
fn tracked(tree: &Path, paths: &[&str]) -> Result<BTreeSet<String>> {
    let mut tracked = BTreeSet::new();
    for chunk in paths.chunks(PATHSPECS) {
        let mut cmd = git();
        cmd.arg("--literal-pathspecs")
            .arg("-C")
            .arg(tree)
            .args(["ls-files", "-z", "--cached", "--"])
            .args(chunk);
        let out = cmd.output().context("could not run git")?;
        check(&cmd, &out)?;
        tracked.extend(
            out.stdout
                .split(|&b| b == 0)
                .filter_map(|entry| std::str::from_utf8(entry).ok())
                .filter(|path| !path.is_empty())
                .map(str::to_owned),
        );
    }
    Ok(tracked)
}

fn gone(err: &io::Error) -> bool {
    matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// A file in a tree, read to send.
pub enum Loaded {
    Change(Change, Held),
    /// Over [`MAX_FILE`] once compressed.
    TooLarge,
    /// Removed since it was saved; its removal is on its way.
    Gone,
}

/// Reads the file at `path` in `tree`, compressing its bytes.
pub fn read(tree: &Path, path: &str) -> Result<Loaded> {
    let full = tree.join(path);
    let meta = match fs::symlink_metadata(&full) {
        Err(err) if gone(&err) => return Ok(Loaded::Gone),
        result => result.with_context(|| format!("could not look at {}", full.display()))?,
    };
    if meta.file_type().is_symlink() {
        let target = match fs::read_link(&full) {
            Err(err) if gone(&err) => return Ok(Loaded::Gone),
            result => result.with_context(|| format!("could not read {}", full.display()))?,
        };
        let Some(target) = target.to_str() else {
            bail!("{} links to a path that is not UTF-8", full.display());
        };
        let held = Held {
            hash: *blake3::hash(target.as_bytes()).as_bytes(),
            kind: Kind::Link,
        };
        let change = Change::Link {
            path: path.to_owned(),
            target: target.to_owned(),
        };
        return Ok(Loaded::Change(change, held));
    }
    // A socket or a pipe, which git does not keep either.
    if !meta.is_file() {
        return Ok(Loaded::Gone);
    }
    let exec = meta.permissions().mode() & 0o100 != 0;
    let file = match fs::File::open(&full) {
        Err(err) if gone(&err) => return Ok(Loaded::Gone),
        result => result.with_context(|| format!("could not open {}", full.display()))?,
    };
    let Some((data, hash)) =
        pack(file).with_context(|| format!("could not read {}", full.display()))?
    else {
        return Ok(Loaded::TooLarge);
    };
    let held = Held {
        hash,
        kind: if exec { Kind::Exec } else { Kind::File },
    };
    let change = Change::File {
        path: path.to_owned(),
        data: Blob(data),
        exec,
    };
    Ok(Loaded::Change(change, held))
}

/// `file`'s bytes compressed, and their hash, in one pass, or `None` once
/// they pass [`MAX_FILE`] compressed, reading no further.
pub(super) fn pack(file: impl io::Read) -> io::Result<Option<(Vec<u8>, Hash)>> {
    let over = Cell::new(false);
    let failed = Cell::new(None);
    let mut hasher = blake3::Hasher::new();
    let mut out = Capped {
        data: Vec::new(),
        over: &over,
    };
    let source = Source {
        file,
        hasher: &mut hasher,
        over: &over,
        failed: &failed,
    };
    ruzstd::encoding::compress(
        source,
        &mut out,
        ruzstd::encoding::CompressionLevel::Fastest,
    );
    if let Some(err) = failed.take() {
        return Err(err);
    }
    if over.get() {
        return Ok(None);
    }
    Ok(Some((out.data, *hasher.finalize().as_bytes())))
}

/// A file's bytes on their way to the compressor, hashed as they pass.
/// Neither it nor [`Capped`] ever fails, as the compressor panics on an
/// error: a read that fails is kept aside and ends the file, and so does
/// the output passing its cap.
struct Source<'a, R> {
    file: R,
    hasher: &'a mut blake3::Hasher,
    over: &'a Cell<bool>,
    failed: &'a Cell<Option<io::Error>>,
}

impl<R: io::Read> io::Read for Source<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.over.get() {
            return Ok(0);
        }
        match self.file.read(buf) {
            Ok(n) => {
                self.hasher.update(&buf[..n]);
                Ok(n)
            }
            Err(err) => {
                self.failed.set(Some(err));
                Ok(0)
            }
        }
    }
}

/// The compressed bytes, up to [`MAX_FILE`].
struct Capped<'a> {
    data: Vec<u8>,
    over: &'a Cell<bool>,
}

impl Write for Capped<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.data.len() + buf.len() > MAX_FILE {
            self.over.set(true);
        } else if !self.over.get() {
            self.data.extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
