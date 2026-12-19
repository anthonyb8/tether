//! Watching the mirrored trees on the server with inotify, so nothing
//! polls: each tree's HEAD, in its repository's `worktrees/<id>/`, and the
//! repository's branches, in `refs/heads` and `packed-refs`, so a commit, a
//! checkout or a branch moved anywhere is seen. Every folder under the
//! roots above the trees is watched too, for a tree made or removed.
//!
//! Each tree under the roots is a linked worktree, whose `.git` file names
//! its repository's git directory, which lies outside the roots.
//!
//! A change to which trees or folders there are watches everything afresh
//! and reads every repository again; a change to a repository's HEADs or
//! branches reads that repository alone.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

use super::server::{Server, Source, Walk};
use super::{branches, git_in, refs, remotes};
use crate::bench::Charge;
use crate::inotify::{Event, Inotify};
use crate::protocol::{Branch, Ref, Remote, Repo, Tree};

/// How long after a change the repositories it touched are read, so a
/// burst of them, as a rebase makes, is read once, and well inside the 2 s
/// a commit has to reach the laptop.
const SETTLE: Duration = Duration::from_millis(150);

/// How deep below a root trees are looked for: a pool's trees are three
/// folders down, as `<root>/<pool>/<n>/<repo>`.
const DEPTH: usize = 6;

/// What a watch is on, which says what its events mean.
enum Scope {
    /// A folder under a root above the trees.
    Layout,
    /// A repository's git directory, for `packed-refs`.
    Common(PathBuf),
    /// Its `worktrees/`, for a tree added or removed.
    Worktrees,
    /// A tree's `worktrees/<id>/` in the repository at this git directory,
    /// for its HEAD.
    Admin(PathBuf),
    /// A folder in its `refs/heads`, for a branch.
    Refs(PathBuf),
}

/// Watches until the hub exits, or inotify fails.
pub fn run(server: &Arc<Server>) {
    loop {
        if let Err(err) = watch(server) {
            eprintln!("tether hub: the mirror stopped watching trees: {err:#}");
            return;
        }
    }
}

/// Watches the trees as they are now, until that changes.
fn watch(server: &Arc<Server>) -> Result<()> {
    let charge = Charge::start();
    let mut layout = Vec::new();
    let mut repos = BTreeSet::new();
    let mut whole = server.roots.iter().all(|root| root.is_dir());
    for root in server.watched().iter().filter(|root| root.is_dir()) {
        walk(root, 0, &mut layout, &mut repos, &mut whole);
    }
    let inotify = Inotify::new()?;
    let mut scopes = HashMap::new();
    let mut add = |path: &Path, mask: u32, scope: Scope| match inotify.add(path, mask) {
        Ok(wd) => {
            scopes.insert(wd, scope);
        }
        // Gone since the walk, which the watch above it has seen.
        Err(err) if vanished(&err) => {}
        Err(err) => eprintln!("tether hub: the mirror cannot see changes there: {err:#}"),
    };
    let gone = libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_ONLYDIR;
    let changed = libc::IN_CREATE | libc::IN_DELETE | libc::IN_MOVED_FROM | libc::IN_MOVED_TO;
    for dir in &layout {
        add(dir, changed | gone, Scope::Layout);
    }
    for dir in &repos {
        add(
            dir,
            changed | libc::IN_CLOSE_WRITE | gone,
            Scope::Common(dir.clone()),
        );
        let worktrees = dir.join("worktrees");
        add(&worktrees, changed | gone, Scope::Worktrees);
        for admin in fs::read_dir(&worktrees).into_iter().flatten().flatten() {
            add(
                &admin.path(),
                changed | libc::IN_CLOSE_WRITE | gone,
                Scope::Admin(dir.clone()),
            );
        }
        let mut refs = vec![dir.join("refs/heads")];
        while let Some(folder) = refs.pop() {
            add(
                &folder,
                changed | libc::IN_CLOSE_WRITE | gone,
                Scope::Refs(dir.clone()),
            );
            refs.extend(
                fs::read_dir(&folder)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
                    .map(|entry| entry.path()),
            );
        }
    }
    // Read once the watches are up, so a change made before them is not
    // missed.
    let mut unread = BTreeSet::new();
    for dir in &repos {
        if !publish(server, dir) {
            unread.extend(dir.to_str().map(str::to_owned));
        }
    }
    // A repository with no tree under the roots any more goes once more,
    // without its trees, so the laptop removes its copies of them.
    for key in server.sources() {
        let Some(held) = server.source(&key) else {
            continue;
        };
        if repos.contains(&held.dir) || held.repo.trees.is_empty() {
            continue;
        }
        server.publish(Source {
            repo: Repo {
                trees: Vec::new(),
                ..held.repo.clone()
            },
            dir: held.dir.clone(),
            // Less its detached trees' HEADs, which went with them.
            refs: held
                .refs
                .iter()
                .filter(|name| !name.starts_with("worktrees/"))
                .cloned()
                .collect(),
        });
    }
    server.walked(Walk {
        found: repos
            .iter()
            .filter_map(|dir| dir.to_str().map(str::to_owned))
            .collect(),
        unread,
        whole,
    });

    drop(charge);
    loop {
        let mut dirty = BTreeSet::new();
        let events = settle(&inotify)?;
        let _charge = Charge::start();
        for event in events {
            let watch_gone = libc::IN_Q_OVERFLOW
                | libc::IN_IGNORED
                | libc::IN_DELETE_SELF
                | libc::IN_MOVE_SELF
                | libc::IN_UNMOUNT;
            if event.mask & watch_gone != 0 {
                return Ok(());
            }
            let Some(scope) = scopes.get(&event.wd) else {
                continue;
            };
            let name = event.name.as_bytes();
            let folder = event.mask & libc::IN_ISDIR != 0;
            match scope {
                Scope::Layout if folder || name == b".git" => return Ok(()),
                Scope::Common(_) if name == b"worktrees" => return Ok(()),
                Scope::Common(dir) if name == b"packed-refs" => {
                    dirty.insert(dir.clone());
                }
                Scope::Worktrees if folder => return Ok(()),
                // A tree moved: `git worktree move` rewrites its gitdir.
                Scope::Admin(_) if name == b"gitdir" => return Ok(()),
                Scope::Admin(dir) if name == b"HEAD" => {
                    dirty.insert(dir.clone());
                }
                Scope::Refs(_) if folder => return Ok(()),
                Scope::Refs(dir) if !name.ends_with(b".lock") => {
                    dirty.insert(dir.clone());
                }
                _ => {}
            }
        }
        for dir in &dirty {
            publish(server, dir);
        }
    }
}

/// The events from now until [`SETTLE`] after the first.
fn settle(inotify: &Inotify) -> Result<Vec<Event>> {
    let mut events = inotify.read()?;
    let deadline = Instant::now() + SETTLE;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(events);
        }
        if inotify.ready(left)? {
            events.extend(inotify.read()?);
        }
    }
}

/// Whether a watch failed because its folder is not there to watch.
pub(super) fn vanished(err: &anyhow::Error) -> bool {
    err.downcast_ref::<std::io::Error>().is_some_and(|err| {
        matches!(
            err.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
        )
    })
}

/// Finds, below `dir`, the folders above the trees and each tree's
/// repository, by its git directory, clearing `whole` when a folder could
/// not be read or a tree's repository found.
fn walk(
    dir: &Path,
    depth: usize,
    layout: &mut Vec<PathBuf>,
    repos: &mut BTreeSet<PathBuf>,
    whole: &mut bool,
) {
    layout.push(dir.to_path_buf());
    let Ok(entries) = fs::read_dir(dir) else {
        *whole = false;
        return;
    };
    for entry in entries.flatten() {
        // A link is not followed, so a loop of them cannot hold the walk.
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let path = entry.path();
        match fs::symlink_metadata(path.join(".git")) {
            Ok(meta) if meta.is_file() => match repo_of(&path) {
                Some(repo) => drop(repos.insert(repo)),
                None => *whole = false,
            },
            // A clone of its own rather than a worktree: not mirrored.
            Ok(_) => {}
            Err(_) if depth < DEPTH => walk(&path, depth + 1, layout, repos, whole),
            Err(_) => {}
        }
    }
}

/// The git directory of the repository whose worktree `tree` is.
pub(super) fn repo_of(tree: &Path) -> Option<PathBuf> {
    let link = fs::read_to_string(tree.join(".git")).ok()?;
    let admin = tree.join(link.trim_end().strip_prefix("gitdir: ")?);
    let common = fs::read_to_string(admin.join("commondir")).ok()?;
    admin.join(common.trim_end()).canonicalize().ok()
}

/// Reads the repository at `dir` and sends it on, or says why not; false
/// when it could not be read.
pub(super) fn publish(server: &Arc<Server>, dir: &Path) -> bool {
    match read(dir, &server.watched()) {
        Ok(source) => {
            server.publish(source);
            true
        }
        Err(err) => {
            eprintln!("tether hub: the mirror could not read a repository: {err:#}");
            false
        }
    }
}

/// The repository at `dir` as it is now, with its trees under `roots`.
fn read(dir: &Path, roots: &[PathBuf]) -> Result<Source> {
    let source = dir
        .to_str()
        .with_context(|| format!("{} is not UTF-8", dir.display()))?
        .to_owned();
    let mut branches = branches(dir)?;
    // A remote on this machine's disk means nothing on the laptop.
    let remotes: Vec<Remote> = remotes(dir)?
        .into_iter()
        .filter(|remote| !is_local(&remote.url))
        .collect();
    let crosses = |remote: &str| remotes.iter().any(|r| r.name == remote);
    for branch in &mut branches {
        if branch
            .upstream
            .as_ref()
            .is_some_and(|upstream| !crosses(&upstream.remote))
        {
            branch.upstream = None;
        }
    }
    let tracking = tracking(dir, &branches)?;
    let mut refs: Vec<String> = branches
        .iter()
        .map(|branch| format!("refs/heads/{}", branch.name))
        .chain(tracking.iter().map(|tracked| tracked.name.clone()))
        .collect();
    let mut trees = Vec::new();
    for admin in fs::read_dir(dir.join("worktrees"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let admin_dir = admin.path();
        let Some(id) = admin.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(link) = fs::read_to_string(admin_dir.join("gitdir")) else {
            continue;
        };
        // Relative to the admin folder when worktree.useRelativePaths is set.
        let Some(tree) = admin_dir
            .join(link.trim_end())
            .parent()
            .map(Path::to_path_buf)
        else {
            continue;
        };
        if !roots.iter().any(|root| tree.starts_with(root)) || !tree.join(".git").is_file() {
            continue;
        }
        let Some(path) = tree.to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(head) = fs::read_to_string(admin_dir.join("HEAD")) else {
            continue;
        };
        let head = head.trim_end();
        let (branch, oid) = match head.strip_prefix("ref: refs/heads/") {
            // A branch with no commit yet has nothing to send.
            Some(name) => match branches.iter().find(|branch| branch.name == name) {
                Some(branch) => (Some(name.to_owned()), branch.oid.clone()),
                None => continue,
            },
            // git writes zeros as it adds a tree, before its real HEAD.
            None if head.len() >= 40
                && head.bytes().all(|b| b.is_ascii_hexdigit())
                && head.bytes().any(|b| b != b'0') =>
            {
                refs.push(format!("worktrees/{id}/HEAD"));
                (None, head.to_owned())
            }
            None => continue,
        };
        trees.push(Tree { path, branch, oid });
    }
    trees.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(Source {
        repo: Repo {
            source,
            branches,
            remotes,
            trees,
            tracking,
        },
        dir: dir.to_path_buf(),
        refs,
    })
}

/// The tracking ref of each of `branches`' upstreams that exists, such as
/// `refs/remotes/origin/main`.
fn tracking(dir: &Path, branches: &[Branch]) -> Result<Vec<Ref>> {
    let out = super::run(git_in(dir).args([
        "for-each-ref",
        "--format=%(refname:strip=2)%00%(upstream)",
        "refs/heads",
    ]))?;
    let wanted: BTreeSet<&str> = out
        .lines()
        .filter_map(|line| line.split_once('\0'))
        .filter(|(name, upstream)| {
            upstream.starts_with("refs/remotes/")
                && branches
                    .iter()
                    .any(|branch| branch.name == *name && branch.upstream.is_some())
        })
        .map(|(_, upstream)| upstream)
        .collect();
    Ok(refs(dir, "refs/remotes")?
        .into_iter()
        .filter(|tracked| wanted.contains(tracked.name.as_str()))
        .collect())
}

/// Whether git takes `url` as a path on this machine: a `file://` URL, or
/// anything with neither a scheme nor the `host:path` of scp's syntax.
fn is_local(url: &str) -> bool {
    if let Some((scheme, _)) = url.split_once("://") {
        return scheme.eq_ignore_ascii_case("file");
    }
    match url.find(':') {
        Some(colon) => url[..colon].contains('/'),
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::is_local;

    #[test]
    fn only_remotes_on_this_disk_are_local() {
        for local in [
            "/home/me/.no-mistakes/repos/3292dbcbfb6c.git",
            "../app",
            "file:///srv/app.git",
            "./odd:name",
        ] {
            assert!(is_local(local), "{local}");
        }
        for network in [
            "git@github.com:me/app.git",
            "ssh://git@github.com/me/app.git",
            "https://github.com/me/app.git",
            "server:repos/app.git",
        ] {
            assert!(!is_local(network), "{network}");
        }
    }
}
