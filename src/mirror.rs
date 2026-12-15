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
//! Settings live in `~/.config/tether/mirror.toml`, apart from
//! `config.toml`, which an older tether would refuse for a key it does not
//! know: `enabled` on the laptop, `roots` and `folders` on the server.

#[cfg(target_os = "linux")]
mod files;
#[cfg(target_os = "linux")]
mod folders;
pub mod laptop;
#[cfg(target_os = "linux")]
pub mod server;
#[cfg(target_os = "linux")]
mod watch;

use std::ffi::OsString;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::config;
use crate::protocol::{Ack, Branch, Ref, Remote, Request, TreeStatus, Upstream};

/// The folder trees are mirrored from when `roots` names none.
const DEFAULT_ROOT: &str = "~/.treehouse";

/// What names a tree in a folder's template.
const KEY: &str = "{key}";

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
                    print_trees(&ack.trees);
                }
            }
        }
        return Ok(());
    }
    let Some(stream) = crate::hub::connect(&socket_path()?)? else {
        bail!("no laptop is connected to this machine, and tether connect is not running here");
    };
    stream.set_read_timeout(Some(Request::MirrorStatus.timeout() + crate::hub::MARGIN))?;
    writeln!(
        &stream,
        "{}",
        serde_json::to_string(&Request::MirrorStatus)?
    )?;
    let mut line = String::new();
    BufReader::new(&stream)
        .read_line(&mut line)
        .context("tether connect did not answer")?;
    let ack: Ack =
        serde_json::from_str(&line).context("tether connect's answer was not understood")?;
    match (ack.laptop, ack.error) {
        (_, Some(reason)) => bail!("mirror: off: {reason}"),
        (Some(_), None) => println!("mirror: on, {}", count(&ack.trees)),
        (None, None) => println!(
            "mirror: on, not connected to the server; {} as last updated",
            count(&ack.trees)
        ),
    }
    print_trees(&ack.trees);
    Ok(())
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

fn print_trees(trees: &[TreeStatus]) {
    for tree in trees {
        let short = &tree.oid[..tree.oid.len().min(10)];
        let head = match &tree.branch {
            Some(branch) => format!("on {branch} at {short}"),
            None => format!("detached at {short}"),
        };
        let stale = if tree.stale {
            "; some files saved on the server may be missing from the laptop until a catch-up"
        } else {
            ""
        };
        println!("  {}: {head}, {}{stale}", tree.path, tree.state);
        for file in &tree.skipped {
            println!("    not sent, over 32 MiB compressed: {file}");
        }
    }
}
