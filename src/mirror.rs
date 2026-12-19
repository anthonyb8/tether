//! The mirror: each git worktree under the server's mirror roots, kept on
//! every laptop that turns it on, at the same path, on the same branch and
//! commit, unpushed commits included, so a laptop can carry on when the
//! server is down.
//!
//! The hub on the server watches each tree's HEAD and its repository's
//! branches ([`server`]), and on a change sends the laptop the repository
//! whole: its branches, remotes and trees, with a git bundle of the commits
//! the laptop lacks. The laptop ([`laptop`]) keeps a repository of its own
//! for each, in tether's state directory, with each tree a worktree of it,
//! and never touches a clone of the user's.
//!
//! Each tree's working files follow within 2 s of each save: the hub
//! watches every folder of each tree that git does not ignore ([`files`]),
//! and sends each file saved, tracked or untracked and not ignored, whole
//! and compressed, and each one removed; the laptop writes them into its
//! copy of the tree.
//!
//! Each tree's folders outside it follow too, so an agent's conversation
//! and its keel run can be picked up on the laptop: its Claude transcripts
//! and keel's run state, by default ([`folders`]). A file that only grows,
//! such as a transcript, goes as the bytes added since the laptop's copy,
//! and any other whole.
//!
//! Each time a laptop joins, and whenever a tree's changes may have gone
//! unseen, its copy of each tree catches up: the laptop lists what git on
//! the server cannot tell, its HEAD, each file it holds outside HEAD and
//! each file in the tree's folders, and the hub sends only what differs
//! from the server's, by the same paths as each save. Nothing of it is kept
//! between joins, as the hub rarely outlives a laptop's absence.
//!
//! While the server is down, `tether takeover` on the laptop makes it the
//! writer of each tree ([`takeover`]): the laptop writes nothing of the
//! server's to them from then on, and tells the hub, which sends them
//! nothing and warns on the server that they are taken over.
//!
//! Once the server is back, `tether handback` on the laptop sends it what
//! changed in each tree since ([`handback`]), commits, files and folders,
//! which the hub writes into its trees ([`landing`]), unless the server
//! changed a tree too; then the server is the writer again, and the mirror
//! carries on from there.
//!
//! Settings live in `~/.config/tether/mirror.toml`, apart from
//! `config.toml`, which an older tether would refuse for a key it does not
//! know: `enabled` on the laptop, `roots` and `folders` on the server.

#[cfg(target_os = "linux")]
mod files;
#[cfg(target_os = "linux")]
mod folders;
pub mod handback;
#[cfg(target_os = "linux")]
mod landing;
pub mod laptop;
#[cfg(target_os = "linux")]
pub mod server;
pub mod takeover;
#[cfg(target_os = "linux")]
mod watch;

use std::cell::Cell;
use std::ffi::OsString;
use std::fs;
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::config;
use crate::protocol::{
    Ack, Branch, Hash, Held, Kind, Ref, Remote, Request, TreeState, TreeStatus, Upstream,
};

/// The folder trees are mirrored from when `roots` names none.
const DEFAULT_ROOT: &str = "~/.treehouse";

/// How much of the start of a file that only grows a catch-up compares, so
/// a transcript rewritten on the server while the laptop was away goes
/// whole rather than added to a copy it no longer starts with.
pub const PREFIX: u64 = 64 * 1024;

/// What names a tree in a folder's template.
const KEY: &str = "{key}";

/// The most a file may be once compressed: larger ones are left behind and
/// named in `tether mirror status`.
const MAX_FILE: usize = 32 * 1024 * 1024;

/// The most of a bundle one request carries, either way: far under the
/// link's largest message, and a few seconds at a slow link's speed.
const PIECE: u64 = 16 * 1024 * 1024;

/// The most compressed bytes a batch of files gathers before it is sent,
/// either way; one file up to [`MAX_FILE`] goes alone, still far under the
/// link's largest message.
const BATCH: usize = 16 * 1024 * 1024;

/// The most of a growing file's bytes one change carries, either way, so a
/// transcript's first copy crosses in pieces, each far under the link's
/// largest message.
const CHUNK: u64 = 8 * 1024 * 1024;

/// Each tree's folders outside it that are mirrored when `folders` names
/// none: its Claude transcripts, its keel run, and the runs keel archived.
const DEFAULT_FOLDERS: [&str; 3] = [
    "~/.claude/projects/{key}",
    "~/.local/state/keel/runs/{key}",
    "~/.local/state/keel/runs/archive/{key}",
];

/// `~/.config/tether/mirror.toml`. Every key is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    enabled: Option<bool>,
    roots: Option<Vec<String>>,
    folders: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// On the laptop: whether the server's trees are mirrored here.
    pub enabled: bool,
    /// On the server: the folders whose trees are mirrored.
    pub roots: Vec<PathBuf>,
    /// On the server: each tree's folders outside it that are mirrored, as
    /// templates ending in `/{key}`, which [`folder`] fills in.
    pub folders: Vec<String>,
}

impl Settings {
    pub fn load() -> Result<Settings> {
        let path = config::dir()?.join("mirror.toml");
        let file = match std::fs::read_to_string(&path) {
            Ok(text) => toml::from_str(&text)
                .with_context(|| format!("could not read {}", path.display()))?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => File::default(),
            Err(err) => {
                return Err(err).with_context(|| format!("could not read {}", path.display()));
            }
        };
        let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
        // `~/` as a shell reads it, since that is how a path is written in
        // a config file.
        let expand = |path: String| match path.strip_prefix("~/") {
            Some(rest) => home.join(rest),
            None => PathBuf::from(path),
        };
        let roots = file
            .roots
            .unwrap_or_else(|| vec![DEFAULT_ROOT.to_owned()])
            .into_iter()
            .map(expand)
            .collect();
        let folders = file
            .folders
            .unwrap_or_else(|| DEFAULT_FOLDERS.map(str::to_owned).to_vec())
            .into_iter()
            .map(|template| {
                // The laptop writes only into a folder named after a tree it
                // holds, so the key must be the last part.
                if !template.ends_with(&format!("/{KEY}")) || template.matches(KEY).count() != 1 {
                    bail!(
                        "{} names {template:?} in folders; each must end in /{KEY} and name it once",
                        path.display()
                    );
                }
                expand(template)
                    .into_os_string()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("a folder in {} is not UTF-8", path.display()))
            })
            .collect::<Result<_>>()?;
        Ok(Settings {
            enabled: file.enabled.unwrap_or(false),
            roots,
            folders,
        })
    }
}

/// The key of the tree at `tree` that names its folders, its path with each
/// `/` and `.` as `-`, as Claude and keel name them.
pub fn key(tree: &str) -> String {
    tree.trim_end_matches('/').replace(['/', '.'], "-")
}

/// The folder `template` names for the tree at `tree`.
fn folder(template: &str, tree: &str) -> PathBuf {
    PathBuf::from(template.replace(KEY, &key(tree)))
}

/// Whether the file at `path` only ever grows, a line at a time, so only
/// what is added to it crosses: a transcript, or keel's decisions log.
pub fn grows(path: &str) -> bool {
    path.ends_with(".jsonl") || path.ends_with(".tsv")
}

/// The files of the tree at `tree` outside its HEAD, by their paths in it:
/// changed, removed, or untracked and not ignored. With `refresh` unset,
/// git takes no lock on the index to refresh it, so a git command of the
/// user's on the server never finds it held.
fn outside(tree: &Path, refresh: bool) -> Result<Vec<String>> {
    let mut cmd = git();
    if !refresh {
        cmd.arg("--no-optional-locks");
    }
    cmd.arg("-C").arg(tree).args([
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--no-renames",
        "--ignore-submodules=all",
    ]);
    let out = cmd.output().context("could not run git")?;
    check(&cmd, &out)?;
    // Each entry is two status letters, a space and the path; a name the
    // link cannot carry is left out, and a trailing `/` is a repository of
    // its own.
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter_map(|entry| std::str::from_utf8(entry.get(3..)?).ok())
        .filter(|path| !path.is_empty() && !path.ends_with('/'))
        .map(str::to_owned)
        .collect())
}

/// The file or link at `path` as a laptop holds it, `None` when there is
/// none, or something git does not keep, such as a folder.
fn held(path: &Path) -> io::Result<Option<Held>> {
    let meta = match fs::symlink_metadata(path) {
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        result => result?,
    };
    if meta.file_type().is_symlink() {
        let target = fs::read_link(path)?;
        return Ok(target.to_str().map(|target| Held {
            hash: *blake3::hash(target.as_bytes()).as_bytes(),
            kind: Kind::Link,
        }));
    }
    if !meta.is_file() {
        return Ok(None);
    }
    let mut hasher = blake3::Hasher::new();
    io::copy(&mut fs::File::open(path)?, &mut hasher)?;
    Ok(Some(Held {
        hash: *hasher.finalize().as_bytes(),
        kind: if meta.permissions().mode() & 0o100 != 0 {
            Kind::Exec
        } else {
            Kind::File
        },
    }))
}

/// The hash of the first `len` bytes of the file at `path`, `None` when it
/// is gone or shorter.
fn hash_of(path: &Path, len: u64) -> io::Result<Option<Hash>> {
    let file = match fs::File::open(path) {
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        result => result?,
    };
    let mut hasher = blake3::Hasher::new();
    let read = io::copy(&mut file.take(len), &mut hasher)?;
    Ok((read == len).then(|| *hasher.finalize().as_bytes()))
}

/// Whether a folder on the way from `root` to `rel`, a path a laptop named
/// inside it, is a link on this machine, through which reading `rel` would
/// leave `root`. A folder not there is no way out.
fn through_link(root: &Path, rel: &Path) -> bool {
    let Some(parent) = rel.parent() else {
        return false;
    };
    let mut dir = root.to_path_buf();
    parent.components().any(|part| {
        dir.push(part);
        fs::symlink_metadata(&dir).is_ok_and(|meta| meta.file_type().is_symlink())
    })
}

/// What a catch-up compares of a file in a tree's folder that is `len`
/// bytes long: its first [`PREFIX`] bytes when it only grows, else all.
fn compared(path: &str, len: u64) -> u64 {
    if grows(path) { len.min(PREFIX) } else { len }
}

/// git, with nothing from the environment choosing its repository, and no
/// hooks of the user's run on what tether does, such as a checkout's.
fn git() -> Command {
    let mut cmd = Command::new("git");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
    ] {
        cmd.env_remove(var);
    }
    cmd.env("LC_ALL", "C")
        .args(["-c", "core.hooksPath=/dev/null"])
        .stdin(Stdio::null());
    cmd
}

/// Runs a git command, failing with what it said on stderr.
fn run(cmd: &mut Command) -> Result<String> {
    let out = cmd.output().context("could not run git")?;
    check(cmd, &out)?;
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Runs a git command with `input` on its stdin.
fn run_with(cmd: &mut Command, input: &[u8]) -> Result<String> {
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("could not run git")?;
    // Written on a thread, so git filling its stdout while this fills its
    // stdin cannot leave each waiting on the other.
    let mut stdin = child.stdin.take().context("git has no stdin")?;
    let input = input.to_vec();
    let writing = std::thread::spawn(move || stdin.write_all(&input));
    let out = child.wait_with_output().context("could not run git")?;
    let _ = writing.join();
    check(cmd, &out)?;
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// git on the repository whose git directory is `dir`.
fn git_in(dir: &Path) -> Command {
    let mut flag = OsString::from("--git-dir=");
    flag.push(dir);
    let mut cmd = git();
    cmd.arg(flag);
    cmd
}

/// Every local branch of the repository at `dir`, with its upstream.
fn branches(dir: &Path) -> Result<Vec<Branch>> {
    let out = run(git_in(dir).args([
        "for-each-ref",
        "--format=%(refname:strip=2)%00%(objectname)%00%(upstream:remotename)%00%(upstream:remoteref)",
        "refs/heads",
    ]))?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\0');
            let name = fields.next()?.to_owned();
            let oid = fields.next()?.to_owned();
            let remote = fields.next().unwrap_or_default();
            let merge = fields.next().unwrap_or_default();
            let upstream = (!remote.is_empty() && !merge.is_empty()).then(|| Upstream {
                remote: remote.to_owned(),
                merge: merge.to_owned(),
            });
            Some(Branch {
                name,
                oid,
                upstream,
            })
        })
        .collect())
}

/// Every ref under `prefix`, such as `refs/remotes`, in the repository at
/// `dir`.
fn refs(dir: &Path, prefix: &str) -> Result<Vec<Ref>> {
    let out = run(git_in(dir).args([
        "for-each-ref",
        "--format=%(refname)%00%(objectname)",
        prefix,
    ]))?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let (name, oid) = line.split_once('\0')?;
            Some(Ref {
                name: name.to_owned(),
                oid: oid.to_owned(),
            })
        })
        .collect())
}

/// Every remote of the repository at `dir` that has a URL.
fn remotes(dir: &Path) -> Result<Vec<Remote>> {
    let mut cmd = git_in(dir);
    cmd.args([
        "config",
        "--null",
        "--get-regexp",
        r"^remote\..*\.(url|fetch)$",
    ]);
    let out = cmd.output().context("could not run git")?;
    // git config exits 1 when no key matches.
    if out.status.code() == Some(1) {
        return Ok(Vec::new());
    }
    check(&cmd, &out)?;
    let mut remotes: Vec<Remote> = Vec::new();
    for entry in String::from_utf8_lossy(&out.stdout).split_terminator('\0') {
        let Some((key, value)) = entry.split_once('\n') else {
            continue;
        };
        let Some((name, var)) = key
            .strip_prefix("remote.")
            .and_then(|rest| rest.rsplit_once('.'))
        else {
            continue;
        };
        let at = match remotes.iter().position(|remote| remote.name == name) {
            Some(at) => at,
            None => {
                remotes.push(Remote {
                    name: name.to_owned(),
                    url: String::new(),
                    fetch: Vec::new(),
                });
                remotes.len() - 1
            }
        };
        let remote = &mut remotes[at];
        match var {
            "url" if remote.url.is_empty() => value.clone_into(&mut remote.url),
            "fetch" => remote.fetch.push(value.to_owned()),
            _ => {}
        }
    }
    remotes.retain(|remote| !remote.url.is_empty());
    Ok(remotes)
}

/// Fails with what `cmd` said on stderr when it did not succeed.
fn check(cmd: &Command, out: &Output) -> Result<()> {
    if out.status.success() {
        return Ok(());
    }
    // The subcommand, past the options before it and their values.
    let mut args = cmd.get_args().map(|arg| arg.to_string_lossy());
    let mut what = Default::default();
    while let Some(arg) = args.next() {
        if arg == "-c" || arg == "-C" {
            args.next();
        } else if !arg.starts_with('-') {
            what = arg;
            break;
        }
    }
    bail!(
        "git {what} failed: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    )
}

/// The folder `tether bench` saves its probe in, a tree of a repository of
/// tether's own, which the hub mirrors as it does the trees under the
/// roots, so the probe goes the way a save does.
#[cfg(target_os = "linux")]
pub fn probe_root() -> Result<PathBuf> {
    Ok(config::state_dir()?.join("probe"))
}

/// The probe's tree, made the first time.
#[cfg(target_os = "linux")]
pub fn probe_tree() -> Result<PathBuf> {
    let root = probe_root()?;
    let tree = root.join("tree");
    if tree.join(".git").is_file() {
        return Ok(tree);
    }
    // A repository with a folder of its own, which the hub does not
    // mirror, as it mirrors only linked worktrees.
    let repo = root.join("repo");
    if !repo.join(".git").is_dir() {
        std::fs::create_dir_all(&repo)
            .with_context(|| format!("could not create {}", repo.display()))?;
        run(git().arg("-C").arg(&repo).args(["init", "--quiet"]))?;
        run(git().arg("-C").arg(&repo).args([
            "-c",
            "user.name=tether",
            "-c",
            "user.email=tether@localhost",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "--allow-empty",
            "--message=tether bench's probe",
        ]))?;
    }
    run(git()
        .arg("-C")
        .arg(&repo)
        .args(["worktree", "add", "--quiet", "--detach"])
        .arg(&tree))?;
    Ok(tree)
}

/// The git tree of every working file of the tree at `root` that git does
/// not ignore, as `git add -A` into an empty index and `git write-tree`
/// make it, so the same files give the same id on either machine. The
/// index is one of its own, so the tree's own is left as it is.
fn working_tree(root: &Path) -> Result<String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = config::cache_dir()?.join("mirror");
    fs::create_dir_all(&dir).with_context(|| format!("could not create {}", dir.display()))?;
    let index = dir.join(format!(
        "index-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_file(&index);
    let written = run(git()
        .arg("-C")
        .arg(root)
        .env("GIT_INDEX_FILE", &index)
        .args(["add", "-A"]))
    .and_then(|_| {
        run(git()
            .arg("-C")
            .arg(root)
            .env("GIT_INDEX_FILE", &index)
            .arg("write-tree"))
    });
    let _ = fs::remove_file(&index);
    Ok(written?.trim_end().to_owned())
}

/// The commit the tree at `root` has checked out.
fn head_of(root: &Path) -> Result<String> {
    let mut cmd = git();
    cmd.arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "--quiet", "HEAD"]);
    Ok(run(&mut cmd)?.trim_end().to_owned())
}

/// The branch the tree at `root` is on, `None` for a detached HEAD.
fn branch_of(root: &Path) -> Result<Option<String>> {
    let mut cmd = git();
    cmd.arg("-C").arg(root).args(["symbolic-ref", "-q", "HEAD"]);
    let out = cmd.output().context("could not run git")?;
    // symbolic-ref exits 1 for a detached HEAD.
    if out.status.code() == Some(1) {
        return Ok(None);
    }
    check(&cmd, &out)?;
    let name = String::from_utf8_lossy(&out.stdout);
    Ok(name
        .trim_end()
        .strip_prefix("refs/heads/")
        .map(str::to_owned))
}

/// A UTC time, `secs` since the Unix epoch, as `20261215T013050Z`, which
/// names what a handback saves and sorts by when.
fn stamp(secs: u64) -> String {
    let (days, rest) = (secs / 86400, secs % 86400);
    // Days since 1970-01-01 to a civil date, after Howard Hinnant's
    // `civil_from_days`, so no calendar crate is needed for a name.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

/// Saves the working files of the tree at `root` as a commit on its HEAD,
/// named by a ref of its own in its repository, `refs/tether/kept/` and
/// the time, as `side` (the server or this laptop) had them before a
/// handback put the other's version in their place. Returns the ref: one
/// already kept of the same files on the same HEAD, so a handback run
/// again after one that failed keeps no second copy.
fn save_state(root: &Path, side: &str, at: u64) -> Result<String> {
    let files = working_tree(root)?;
    let head = head_of(root)?;
    let kept = run(git().arg("-C").arg(root).args([
        "for-each-ref",
        "--format=%(refname) %(tree) %(parent)",
        "refs/tether/kept/",
    ]))?;
    if let Some(name) = kept.lines().find_map(|line| {
        let mut words = line.split(' ');
        let name = words.next()?;
        (words.next() == Some(files.as_str()) && words.next() == Some(head.as_str()))
            .then(|| name.to_owned())
    }) {
        return Ok(name);
    }
    let message = format!(
        "{side}'s version of {}, kept by tether handback",
        root.display()
    );
    let commit = run(git().arg("-C").arg(root).args([
        "-c",
        "user.name=tether",
        "-c",
        "user.email=tether@localhost",
        "commit-tree",
        &files,
        "-p",
        &head,
        "-m",
        &message,
    ]))?;
    let commit = commit.trim_end();
    let base = format!("refs/tether/kept/{}", stamp(at));
    // A ref made only where none is, so two trees of one repository saved
    // in the same second each keep their own.
    for n in 1.. {
        let name = if n == 1 {
            base.clone()
        } else {
            format!("{base}-{n}")
        };
        let made = run(git()
            .arg("-C")
            .arg(root)
            .args(["update-ref", &name, commit, ""]));
        if made.is_ok() {
            return Ok(name);
        }
        if n == 100 {
            made?;
        }
    }
    unreachable!("the loop returns or fails by its 100th name")
}

/// Copies each of `files`, a folder and a path in it, to the same path
/// under `~/.local/state/tether/kept/` and the name of `kept`, the ref
/// [`save_state`] kept the tree's working files under, as a side had them
/// before a handback put the other's version in their place, and returns
/// where they went, `None` when there were none. A file is never read
/// through a link, which could lead out of its folder, and a copy kept
/// before under the same name is written over.
fn aside(files: &[(PathBuf, String)], kept: &str) -> Result<Option<PathBuf>> {
    if files.is_empty() {
        return Ok(None);
    }
    let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
    let name = kept.strip_prefix("refs/tether/kept/").unwrap_or(kept);
    let to = config::state_dir()?.join("kept").join(name);
    for (folder, path) in files {
        let rel = Path::new(path);
        let plain = rel
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)));
        if !plain || through_link(folder, rel) {
            bail!("{path:?} is not a plain path in {}", folder.display());
        }
        let from = folder.join(rel);
        let mut source = match fs::File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&from)
        {
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            result => result.with_context(|| format!("could not read {}", from.display()))?,
        };
        let under = folder.strip_prefix(&home).unwrap_or(folder);
        let under = under.strip_prefix("/").unwrap_or(under);
        let target = to.join(under).join(rel);
        if let Some(dir) = target.parent() {
            fs::create_dir_all(dir)
                .with_context(|| format!("could not create {}", dir.display()))?;
        }
        let mut copy = fs::File::options()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&target)
            .with_context(|| format!("could not write {}", target.display()))?;
        io::copy(&mut source, &mut copy)
            .with_context(|| format!("could not copy {}", from.display()))?;
    }
    Ok(Some(to))
}

/// A BLAKE3 hash written as hex, as a takeover records each file's, read
/// back; `None` when it is not one.
fn unhex(text: &str) -> Option<Hash> {
    let mut hash = [0; 32];
    if text.len() != 64 {
        return None;
    }
    for (byte, pair) in hash.iter_mut().zip(text.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(hash)
}

/// Whether the repository at `dir` has `older` and it is in `newer`'s
/// history; false when it lacks either.
fn ancestor(dir: &Path, older: &str, newer: &str) -> Result<bool> {
    let mut cmd = git_in(dir);
    cmd.args([
        "merge-base",
        "--is-ancestor",
        "--end-of-options",
        older,
        newer,
    ]);
    let out = cmd.output().context("could not run git")?;
    match out.status.code() {
        Some(0) => Ok(true),
        // 1 when it is not; 128 when either commit is not here.
        Some(1 | 128) => Ok(false),
        _ => {
            check(&cmd, &out)?;
            Ok(false)
        }
    }
}

/// Those of `oids` the repository at `dir` has, which alone can be left
/// out of a bundle.
fn present(dir: &Path, oids: &[String]) -> Result<Vec<String>> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }
    let out = run_with(
        git_in(dir).args(["cat-file", "--batch-check=%(objectname) %(objecttype)"]),
        format!("{}\n", oids.join("\n")).as_bytes(),
    )?;
    Ok(out
        .lines()
        .filter_map(|line| line.strip_suffix(" commit"))
        .map(str::to_owned)
        .collect())
}

/// The socket a running `tether connect` answers the laptop's mirror
/// commands on.
fn socket_path() -> Result<PathBuf> {
    Ok(config::runtime_dir()?.join("tether-connect.sock"))
}

/// `tether mirror status`: on the server, each laptop the mirror sends to
/// and how far behind each of its trees is; on a laptop, the same for
/// itself, as the hub sees it, or as last updated when not connected.
pub fn status() -> Result<()> {
    let acks = crate::relay::answers(&Request::MirrorStatus)?;
    if !acks.is_empty() {
        // A hub answered, so this is the server.
        for ack in acks {
            match (ack.laptop, ack.error) {
                (None, Some(reason)) => println!("mirror: {reason}"),
                (laptop, Some(reason)) => {
                    println!("mirror to {}: off: {reason}", name(laptop))
                }
                (laptop, None) => {
                    println!("mirror to {}: {}", name(laptop), count(&ack.trees));
                    print_trees(&ack.trees, false);
                }
            }
        }
        return Ok(());
    }
    let Some(ack) = ask_connect(&Request::MirrorStatus)? else {
        bail!("no laptop is connected to this machine, and tether connect is not running here");
    };
    match (ack.laptop, ack.error) {
        (_, Some(reason)) => bail!("mirror: off: {reason}"),
        (Some(_), None) => println!("mirror: on, {}", count(&ack.trees)),
        (None, None) => println!(
            "mirror: on, not connected to the server; {} as last updated",
            count(&ack.trees)
        ),
    }
    print_trees(&ack.trees, true);
    Ok(())
}

/// Sends `request` to the `tether connect` running on this laptop, on its
/// socket, and returns its answer, `None` when none is running.
fn ask_connect(request: &Request) -> Result<Option<Ack>> {
    let Some(stream) = crate::hub::connect(&socket_path()?)? else {
        return Ok(None);
    };
    stream.set_read_timeout(Some(request.timeout() + crate::hub::MARGIN))?;
    writeln!(&stream, "{}", serde_json::to_string(request)?)?;
    let mut line = String::new();
    BufReader::new(&stream)
        .read_line(&mut line)
        .context("tether connect did not answer")?;
    serde_json::from_str(&line)
        .context("tether connect's answer was not understood")
        .map(Some)
}

fn name(laptop: Option<String>) -> String {
    laptop.unwrap_or_else(|| "a laptop".into())
}

fn count(trees: &[TreeStatus]) -> String {
    match trees.len() {
        1 => "1 tree".into(),
        n => format!("{n} trees"),
    }
}

/// Each tree, and on the laptop, which keeps the time, when it last caught
/// up.
fn print_trees(trees: &[TreeStatus], laptop: bool) {
    let now = crate::state::now();
    for tree in trees {
        let short = &tree.oid[..tree.oid.len().min(10)];
        let head = match &tree.branch {
            Some(branch) => format!("on {branch} at {short}"),
            None => format!("detached at {short}"),
        };
        let caught_up = match tree.caught_up {
            _ if !laptop => String::new(),
            Some(at) => format!(", caught up {}", ago(now.saturating_sub(at))),
            None => ", not caught up yet".into(),
        };
        let stale = if tree.stale {
            "; some files saved on the server may be missing from the laptop until a catch-up"
        } else if tree.state == TreeState::TakenOver && !laptop {
            "; work in it on this server blocks handing it back"
        } else {
            ""
        };
        println!("  {}: {head}, {}{caught_up}{stale}", tree.path, tree.state);
        for file in &tree.skipped {
            println!("    not sent, over 32 MiB compressed: {file}");
        }
    }
}

/// How long ago `secs` seconds is, in the largest unit that fits.
fn ago(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs} s ago"),
        60..3600 => format!("{} min ago", secs / 60),
        3600..86400 => format!("{} h ago", secs / 3600),
        86400..172800 => "1 day ago".into(),
        _ => format!("{} days ago", secs / 86400),
    }
}

/// `file`'s bytes compressed, and their hash, in one pass, or `None` once
/// they pass [`MAX_FILE`] compressed, reading no further.
fn pack(file: impl io::Read) -> io::Result<Option<(Vec<u8>, Hash)>> {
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
