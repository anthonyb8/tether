//! The server's side of `tether handback`, inside the hub: how each tree a
//! laptop hands back stands on the server, and writing the laptop's
//! version of it in.
//!
//! The laptop decides, from how a tree stood when it was taken over, which
//! side changed it since; the hub tells it how the tree stands here, and
//! which processes still work in it. A tree whose laptop version wins gets
//! the laptop's files and folders held here, sent by the same requests the
//! mirror sends the laptop, then in one go the laptop's commits from a
//! bundle, its branch and HEAD moved, and those files written in, confined
//! to the tree and to the folders this server's own templates name for it.
//! Until then nothing in the tree changes, so a handback cut off part way
//! is run again as if it never began.
//!
//! A tree the laptop made during the takeover, at a path the server lacks,
//! is made here with `git worktree add` in the same go, after every check,
//! with a branch the laptop made, which is made only where the server has
//! none of its name; a tree or branch made by a return that then fails is
//! removed again. Its files and folders are held and written as any other
//! tree's.
//!
//! Every object id, branch name and path the laptop sends is checked before
//! git sees it, and passed after `--end-of-options` where git takes that,
//! so none is read as an option or as another line of `update-ref --stdin`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::laptop;
use super::server::Source;
use super::{ancestor, branches, check, git, git_in, run, run_with};
use crate::config;
use crate::protocol::{Busy, Change, Holding, Made, Move, Ref, Returning, Since, Stood, Tip};

/// The most of a command line a busy process is named by.
const COMMAND: usize = 80;

/// A short name for `text`, a path, to name a file after.
fn id(text: &str) -> String {
    crate::protocol::hex(&blake3::hash(text.as_bytes()).as_bytes()[..8])
}

/// Where a laptop's bundle for `repo` is spooled on the server.
pub fn spool(repo: &str) -> Result<PathBuf> {
    Ok(config::cache_dir()?
        .join("mirror")
        .join(format!("handback-{}.bundle", id(repo))))
}

/// Where the files a laptop hands back for trees of `repo` are held until
/// they are written in.
fn held(repo: &str) -> Result<PathBuf> {
    Ok(config::cache_dir()?
        .join("mirror")
        .join(format!("handback-{}", id(repo))))
}

/// Forgets what a handback of trees of `repo` left here part way: its
/// bundle and the files held, as one beginning starts again.
pub fn forget(repo: &str) -> Result<()> {
    let _ = fs::remove_file(spool(repo)?);
    match fs::remove_dir_all(held(repo)?) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
            Err(err).context("could not forget a handback that stopped part way")
        }
        _ => Ok(()),
    }
}

/// Changes a laptop hands back for a tree, held until they are written.
#[derive(Serialize, Deserialize)]
pub enum Held {
    Files(Vec<Change>),
    Folder {
        folder: String,
        changes: Vec<Change>,
    },
}

/// Holds `changes` for the tree at `tree`, a tree of `repo`, after its
/// others, once each names a plain path in the tree or in one of its
/// folders that `templates` name.
pub fn hold(repo: &str, tree: &str, changes: &Held, templates: &[String]) -> Result<()> {
    let (root, list) = match changes {
        Held::Files(list) => (PathBuf::from(tree), list),
        Held::Folder { folder, changes } => {
            let (root, rel) = in_folders(tree, folder, templates)?;
            if !rel.is_empty() {
                bail!("{folder} is not one of {tree}'s folders on the server");
            }
            (root, changes)
        }
    };
    for change in list {
        let (Change::File { path, .. }
        | Change::Link { path, .. }
        | Change::Removed { path }
        | Change::Append { path, .. }) = change;
        laptop::inside(&root, path)?;
    }
    let dir = held(repo)?.join(id(tree));
    fs::create_dir_all(&dir).with_context(|| format!("could not create {}", dir.display()))?;
    let next = fs::read_dir(&dir)?.count();
    let file = dir.join(format!("{next:08}"));
    fs::write(&file, postcard::to_stdvec(changes)?)
        .with_context(|| format!("could not write {}", file.display()))
}

/// The changes held for the tree at `tree`, a tree of `repo`, in the order
/// they came.
fn held_changes(repo: &str, tree: &str) -> Result<Vec<Held>> {
    let dir = held(repo)?.join(id(tree));
    let mut files: Vec<PathBuf> = match fs::read_dir(&dir) {
        Ok(entries) => entries.flatten().map(|entry| entry.path()).collect(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err).with_context(|| format!("could not read {}", dir.display())),
    };
    files.sort();
    files
        .iter()
        .map(|file| {
            let bytes =
                fs::read(file).with_context(|| format!("could not read {}", file.display()))?;
            Ok(postcard::from_bytes::<Held>(&bytes)?)
        })
        .collect()
}

/// Writes the changes held for the tree at `tree`, a tree of `repo`, in
/// the order they came.
fn write_held(repo: &str, tree: &str, templates: &[String]) -> Result<()> {
    for held in held_changes(repo, tree)? {
        match held {
            Held::Files(changes) => laptop::change_files(Path::new(tree), &changes)?,
            Held::Folder { folder, changes } => {
                let (root, _) = in_folders(tree, &folder, templates)?;
                let lengths = laptop::change_folder(&root, &changes)?;
                if let Some(length) = lengths.first() {
                    bail!(
                        "{} in {folder} has {} bytes on the server, not what the laptop added to",
                        length.path,
                        length.len
                    );
                }
            }
        }
    }
    Ok(())
}

/// Fails unless `oid` is a git object id, of SHA-1 or SHA-256, as git
/// writes them.
fn oid(oid: &str) -> Result<()> {
    let hex = oid
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !hex || !matches!(oid.len(), 40 | 64) {
        bail!("{oid:?} is not a git object id");
    }
    Ok(())
}

/// Fails unless `name` is a branch name git takes, and one with no space
/// or control character, nor anything git would read as another branch.
fn branch(name: &str) -> Result<()> {
    let odd = name.is_empty()
        || name.starts_with('-')
        || name.contains("@{")
        || name.chars().any(|c| c.is_whitespace() || c.is_control());
    let taken = !odd
        && git()
            .arg("check-ref-format")
            .arg(format!("refs/heads/{name}"))
            .output()
            .context("could not run git")?
            .status
            .success();
    if !taken {
        bail!("{name:?} is not a branch name");
    }
    Ok(())
}

/// Fails unless `name` is a branch's whole ref name.
fn full(name: &str) -> Result<()> {
    match name.strip_prefix("refs/heads/") {
        Some(short) => branch(short),
        None => bail!("{name:?} is not a branch"),
    }
}

/// Fails unless `tree` is an absolute path written plainly, with no `.`,
/// `..` or doubled or trailing `/`, so the path checked is the one git is
/// given and the one the server's trees are named by.
fn plain(tree: &str) -> Result<()> {
    let path = Path::new(tree);
    let rebuilt: PathBuf = path.components().collect();
    let plain = path
        .components()
        .all(|part| matches!(part, Component::RootDir | Component::Normal(_)));
    if !path.is_absolute() || !plain || rebuilt.as_os_str() != path.as_os_str() {
        bail!("{tree:?} is not a plain absolute path");
    }
    Ok(())
}

/// Whether `oid` is all zeros, as the `from` of a branch the laptop made.
fn zero(oid: &str) -> bool {
    oid.bytes().all(|b| b == b'0')
}

/// Fails unless what a laptop says of a tree at the takeover is made of
/// object ids, branch names and paths git can be given.
fn since_ok(since: &Since) -> Result<()> {
    oid(&since.head)?;
    oid(&since.files)?;
    if let Some(name) = &since.branch {
        branch(name)?;
    }
    for entry in &since.outside {
        if let Some(blob) = &entry.oid {
            oid(blob)?;
        }
        if !matches!(entry.mode, 0o100644 | 0o100755 | 0o120000 | 0o160000) {
            bail!("{:o} is not a mode git gives a file", entry.mode);
        }
        if entry.path.is_empty() || entry.path.contains('\0') {
            bail!("{:?} is not a path", entry.path);
        }
    }
    Ok(())
}

/// Fails unless a compare a laptop asks names only object ids, branches
/// and paths git can be given.
pub fn compare_ok(branches: &[Ref], trees: &[Since], made: &[String]) -> Result<()> {
    for tip in branches {
        full(&tip.name)?;
        oid(&tip.oid)?;
    }
    made.iter().try_for_each(|tree| plain(tree))?;
    trees.iter().try_for_each(since_ok)
}

/// Fails unless a return a laptop asks names only object ids, branches and
/// paths git can be given.
pub fn return_ok(moves: &[Move], trees: &[Returning], made: &[Made]) -> Result<()> {
    for moved in moves {
        full(&moved.name)?;
        oid(&moved.from)?;
        oid(&moved.to)?;
    }
    for tree in made {
        plain(&tree.tree)?;
        oid(&tree.head)?;
        if let Some(name) = &tree.branch {
            branch(name)?;
        }
    }
    for tree in trees {
        oid(&tree.head)?;
        if let Some(name) = &tree.branch {
            branch(name)?;
        }
        if tree.since.tree != tree.tree || tree.seen.tree != tree.tree {
            bail!("{} is handed back as another tree", tree.tree);
        }
        since_ok(&tree.since)?;
    }
    Ok(())
}

/// How the server's branches stand, given the laptop's, `laptop`.
pub fn tips(dir: &Path, laptop: &[Ref]) -> Result<Vec<Tip>> {
    let trees = laptop::worktrees(dir)?;
    branches(dir)?
        .into_iter()
        .map(|branch| {
            let name = format!("refs/heads/{}", branch.name);
            let theirs = laptop.iter().find(|tip| tip.name == name);
            let holds = match theirs {
                Some(tip) if tip.oid == branch.oid => true,
                Some(tip) => ancestor(dir, &tip.oid, &branch.oid)?,
                None => false,
            };
            let checked_out = trees
                .iter()
                .filter(|tree| tree.branch.as_deref() == Some(branch.name.as_str()))
                .filter_map(|tree| tree.path.to_str().map(str::to_owned))
                .collect();
            Ok(Tip {
                name,
                oid: branch.oid,
                holds,
                checked_out,
            })
        })
        .collect()
}

/// How the tree `since` names, a tree of `source`, stands on the server,
/// with its folders that `templates` name.
pub fn stood(source: &Source, since: &Since, templates: &[String]) -> Stood {
    if !source.repo.trees.iter().any(|tree| tree.path == since.tree) {
        return missing(
            &since.tree,
            "the server has no such tree under its mirror roots now",
        );
    }
    let mut stood = missing(&since.tree, "");
    stood.missing = None;
    if let Err(err) = read(&mut stood, since, templates) {
        stood.missing = Some(format!("could not read it on the server: {err:#}"));
    }
    stood
}

/// The tree at `tree`, which the server cannot take back, and why.
pub fn missing(tree: &str, why: &str) -> Stood {
    Stood {
        tree: tree.to_owned(),
        missing: Some(why.to_owned()),
        busy: Vec::new(),
        head: String::new(),
        branch: None,
        files: String::new(),
        changed: Vec::new(),
        folders: Vec::new(),
    }
}

/// Where on this server a laptop may make a tree.
pub struct Ground<'a> {
    /// The server's home, which every tree is inside.
    pub home: &'a Path,
    /// The mirror's roots, which every tree is below.
    pub roots: &'a [PathBuf],
    /// Each tree the server mirrors, with the repository it is a tree of.
    pub known: Vec<(PathBuf, String)>,
}

/// What holds the path `tree` on this server, so the tree a laptop made
/// there cannot be made here, `None` when it is free: missing, an empty
/// folder, or a worktree of the repository at `dir` whose folder is gone.
/// A path outside the `ground`'s home or below none of its roots, a root
/// itself, one in a `.git` folder, or one below a link, a file, a tree the
/// server knows, a registered worktree or a folder holding a `.git`, is
/// held too, so git never makes a tree where a link leads nor inside
/// another checkout.
pub fn taken(dir: &Path, tree: &str, ground: &Ground) -> Option<String> {
    let path = Path::new(tree);
    if plain(tree).is_err() || !laptop::in_home(path, ground.home) {
        return Some("it is not a plain path inside the server's home".into());
    }
    if path
        .components()
        .any(|part| matches!(part, Component::Normal(name) if name.eq_ignore_ascii_case(".git")))
    {
        return Some("it is inside a .git folder".into());
    }
    if ground.roots.iter().any(|root| root == path) {
        return Some("it is one of the server's mirror roots".into());
    }
    let Some(root) = ground
        .roots
        .iter()
        .find(|root| path.starts_with(root) && path != root.as_path())
    else {
        let roots: Vec<String> = ground
            .roots
            .iter()
            .map(|root| root.display().to_string())
            .collect();
        return Some(format!(
            "it is outside the server's mirror roots, {}",
            roots.join(", ")
        ));
    };
    let registered = match laptop::worktrees(dir) {
        Ok(trees) => trees,
        Err(err) => {
            return Some(format!(
                "could not list the repository's worktrees: {err:#}"
            ));
        }
    };
    // Each folder above it from the root down; the root itself is the
    // user's to place, as a link if they like.
    let below = path
        .parent()
        .and_then(|parent| parent.strip_prefix(root).ok());
    let mut at = root.clone();
    let mut above = vec![(at.clone(), true)];
    for part in below.into_iter().flat_map(Path::components) {
        at.push(part);
        above.push((at.clone(), false));
    }
    for (at, is_root) in above {
        if let Some((_, repo)) = ground.known.iter().find(|(known, _)| *known == at) {
            return Some(format!(
                "{} above it is the server's tree of {repo}",
                at.display()
            ));
        }
        if registered.iter().any(|wt| wt.path == at) {
            return Some(format!(
                "{} above it is a registered worktree of this repository",
                at.display()
            ));
        }
        match fs::symlink_metadata(&at) {
            Err(err) if err.kind() == ErrorKind::NotFound => break,
            Err(err) => return Some(format!("could not look at {}: {err}", at.display())),
            Ok(_) if is_root => {}
            Ok(meta) if meta.file_type().is_symlink() => {
                return Some(format!("{} above it is a link", at.display()));
            }
            Ok(meta) if !meta.is_dir() => {
                return Some(format!("{} above it is a file", at.display()));
            }
            Ok(_) => {}
        }
        if let Some(what) = git_at(dir, &at) {
            return Some(format!("{} above it holds {what}", at.display()));
        }
    }
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Some(format!("could not look at it: {err}")),
        Ok(meta) if meta.file_type().is_symlink() => return Some("a link is there".into()),
        Ok(meta) if !meta.is_dir() => return Some("a file is there".into()),
        Ok(_) => match fs::read_dir(path).map(|mut entries| entries.next().is_some()) {
            Err(err) => return Some(format!("could not read it: {err}")),
            Ok(true) => {
                return Some(git_at(dir, path).map_or_else(
                    || "a folder with files in it is there".into(),
                    |what| format!("{what} is there"),
                ));
            }
            // An empty folder git fills, unless a worktree is registered
            // there, which would need git told to take it over.
            Ok(false) if registered.iter().any(|wt| wt.path == path) => {
                return Some(
                    "a worktree of this repository is registered there, its folder empty".into(),
                );
            }
            Ok(false) => {}
        },
    }
    if registered.iter().any(|wt| wt.path == path && wt.locked) {
        return Some(
            "a locked worktree of this repository is registered there, with its folder gone".into(),
        );
    }
    None
}

/// What the `.git` in the folder at `path` makes it, `None` when it has
/// none.
fn git_at(dir: &Path, path: &Path) -> Option<String> {
    match fs::symlink_metadata(path.join(".git")) {
        Ok(meta) if meta.is_file() => Some(match super::watch::repo_of(path) {
            Some(repo) if dir.canonicalize().is_ok_and(|dir| dir == repo) => {
                "the server's worktree of this repository".into()
            }
            Some(repo) => format!("a worktree of {}", repo.display()),
            None => "a worktree of a repository the server cannot find".into(),
        }),
        Ok(_) => Some("a git repository".into()),
        Err(_) => None,
    }
}

/// Fills in `stood` from the tree as it is now.
fn read(stood: &mut Stood, since: &Since, templates: &[String]) -> Result<()> {
    let root = Path::new(&since.tree);
    stood.busy = busy(root);
    stood.head = super::head_of(root)?;
    stood.branch = super::branch_of(root)?;
    stood.files = super::working_tree(root)?;
    if stood.files != since.files {
        // Best done: without it, a conflict names no files, and a laptop
        // version that wins is checked whole once it lands.
        stood.changed = changed(root, since, &stood.files).unwrap_or_else(|err| {
            eprintln!(
                "tether hub: could not tell which files of {} changed since the takeover: {err:#}",
                since.tree
            );
            Vec::new()
        });
    }
    stood.folders = folders(since, templates)?;
    Ok(())
}

/// The files of the tree at `root` whose blobs differ between how it stood
/// at the takeover, which `since` describes, and `now`, its git tree now.
/// The tree it stood at is built from its HEAD and the files outside it
/// without their blobs, which only the laptop has, and checked against the
/// id the laptop recorded.
fn changed(root: &Path, since: &Since, now: &str) -> Result<Vec<String>> {
    let index = config::cache_dir()?.join("mirror").join(format!(
        "since-{}-{}",
        std::process::id(),
        crate::protocol::hex(&blake3::hash(since.tree.as_bytes()).as_bytes()[..8])
    ));
    let _ = fs::remove_file(&index);
    let git_with_index = || {
        let mut cmd = git();
        cmd.arg("-C").arg(root).env("GIT_INDEX_FILE", &index);
        cmd
    };
    // A removed file is mode 0 with a blob of zeros, as long as HEAD's id.
    let zeros = "0".repeat(since.head.len());
    let mut lines = Vec::new();
    for entry in &since.outside {
        let line = match &entry.oid {
            Some(oid) => format!("{:o} {oid}\t{}", entry.mode, entry.path),
            None => format!("0 {zeros}\t{}", entry.path),
        };
        lines.extend(line.into_bytes());
        lines.push(0);
    }
    let built = run(git_with_index().args(["read-tree", "--end-of-options", &since.head]))
        .and_then(|_| {
            run_with(
                git_with_index().args(["update-index", "-z", "--index-info"]),
                &lines,
            )
        })
        .and_then(|_| run(git_with_index().args(["write-tree", "--missing-ok"])));
    let _ = fs::remove_file(&index);
    let built = built?;
    let built = built.trim_end();
    if built != since.files {
        bail!(
            "built {built} from what the laptop said, not {}",
            since.files
        );
    }
    let mut diff = git();
    diff.arg("-C").arg(root).args([
        "diff-tree",
        "-r",
        "-z",
        "--name-only",
        "--no-renames",
        "--end-of-options",
        built,
        now,
    ]);
    let out = diff.output().context("could not run git")?;
    check(&diff, &out)?;
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8_lossy(path).into_owned())
        .collect())
}

/// Each file in the tree's folders that the laptop named, or that was
/// written since `since.since`, with its length and the hash of all of it;
/// older ones a laptop's first copy never carried are left out.
fn folders(since: &Since, templates: &[String]) -> Result<Vec<Holding>> {
    let mut held = Vec::new();
    for template in templates {
        let folder = super::folder(template, &since.tree);
        let key = folder.to_string_lossy().into_owned();
        let named: BTreeSet<&str> = since
            .folders
            .iter()
            .filter(|holding| holding.folder == key)
            .flat_map(|holding| holding.files.iter().map(|file| file.path.as_str()))
            .collect();
        let recent = |meta: &fs::Metadata| {
            meta.modified()
                .ok()
                .and_then(|at| at.duration_since(UNIX_EPOCH).ok())
                .is_some_and(|at| at.as_secs() >= since.since)
        };
        let wanted = |path: &str, meta: &fs::Metadata| named.contains(path) || recent(meta);
        if let Some(files) = laptop::kept_where(&folder, true, &wanted)? {
            held.push(Holding { folder: key, files });
        }
    }
    Ok(held)
}

/// Each process on this machine whose working folder is in `tree`, but the
/// hub and the git it runs there itself.
pub fn busy(tree: &Path) -> Vec<Busy> {
    let me = std::process::id();
    let real = tree.canonicalize().unwrap_or_else(|_| tree.to_path_buf());
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut busy: Vec<Busy> = entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .filter(|&pid| pid != me && parent(pid) != Some(me))
        .filter_map(|pid| {
            // Another user's process cannot be read, nor one gone since.
            let cwd = fs::read_link(format!("/proc/{pid}/cwd")).ok()?;
            if !cwd.starts_with(&real) && !cwd.starts_with(tree) {
                return None;
            }
            let line = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
            let words: Vec<String> = line
                .split(|&b| b == 0)
                .filter(|word| !word.is_empty())
                .map(|word| String::from_utf8_lossy(word).into_owned())
                .collect();
            let mut command = words.join(" ");
            if command.chars().count() > COMMAND {
                command = command.chars().take(COMMAND - 3).collect::<String>() + "...";
            }
            Some(Busy { pid, command })
        })
        .collect();
    busy.sort_by_key(|process| process.pid);
    busy
}

/// The parent of process `pid`, from the field after its name in its
/// `stat`, which may itself hold spaces and parentheses.
fn parent(pid: u32) -> Option<u32> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = &stat[stat.rfind(')')? + 1..];
    rest.split_whitespace().nth(1)?.parse().ok()
}

/// Whether the tree `seen` names stands on the server now as `seen` says,
/// its HEAD, branch, working files and folders; says what differs when
/// not.
fn as_seen(source: &Source, since: &Since, seen: &Stood, templates: &[String]) -> Result<()> {
    let now = stood(source, since, templates);
    if let Some(why) = now.missing {
        bail!("{why}");
    }
    let sorted = |held: &[Holding]| {
        let mut held = held.to_vec();
        held.sort_by(|a, b| a.folder.cmp(&b.folder));
        for holding in &mut held {
            holding.files.sort_by(|a, b| a.path.cmp(&b.path));
        }
        held
    };
    let mut what = Vec::new();
    if (&now.head, &now.branch) != (&seen.head, &seen.branch) {
        what.push("its HEAD or branch");
    }
    if now.files != seen.files {
        what.push("its files");
    }
    if sorted(&now.folders) != sorted(&seen.folders) {
        what.push("its transcripts or run files");
    }
    if !what.is_empty() {
        bail!(
            "{} changed on the server since this laptop compared it: {}; run tether handback again",
            seen.tree,
            what.join(", ")
        );
    }
    Ok(())
}

/// The commit `rev` names in the repository at `dir`, when it has one.
fn commit(dir: &Path, rev: &str) -> Option<String> {
    run(git_in(dir).args([
        "rev-parse",
        "--verify",
        "--quiet",
        "--end-of-options",
        &format!("{rev}^{{commit}}"),
    ]))
    .ok()
    .map(|oid| oid.trim_end().to_owned())
}

/// Puts the tree at `root`'s HEAD on `branch`, or detached at `head`.
fn point(root: &Path, branch: Option<&str>, head: &str) -> Result<()> {
    let mut cmd = git();
    cmd.arg("-C").arg(root);
    match branch {
        Some(branch) => cmd.args([
            "symbolic-ref",
            "--end-of-options",
            "HEAD",
            &format!("refs/heads/{branch}"),
        ]),
        None => cmd.args(["update-ref", "--no-deref", "--end-of-options", "HEAD", head]),
    };
    run(&mut cmd).map(drop)
}

/// Puts each of `trees`, trees of `source` handed back by a laptop, on its
/// branch and commit, makes each of `made` as a worktree where its path is
/// free under `home` and `roots`, and writes the files held for each.
/// First each of `trees` must stand as the laptop last saw it, unless the
/// laptop's version wins over the server's, which is saved; then the
/// laptop's commits come from `bundle`, when there is one, and each branch
/// in `moves` moves while it still names what the laptop saw, or is made
/// where the server has none of its name. Where any tree's branch or
/// commit is not as the laptop says, nothing changes; where a later step
/// fails, each tree made goes again, and each branch moved or made goes
/// back, but one a tree already written is on. Returns, for each tree,
/// where what was saved went.
#[allow(clippy::too_many_arguments)]
pub fn give_back(
    source: &Source,
    repo: &str,
    bundle: Option<&Path>,
    moves: &[Move],
    trees: &[Returning],
    made: &[Made],
    templates: &[String],
    ground: &Ground,
) -> Result<Vec<(String, Vec<String>)>> {
    let at = crate::state::now();
    let mut before = Vec::new();
    for tree in trees {
        let root = Path::new(&tree.tree);
        if let Some(process) = busy(root).first() {
            bail!(
                "process {} ({}) on the server is working in {}",
                process.pid,
                process.command,
                tree.tree
            );
        }
        if !tree.save {
            as_seen(source, &tree.since, &tree.seen, templates)?;
        }
        before.push((super::head_of(root)?, super::branch_of(root)?));
    }
    for tree in made {
        if source.has_tree(&tree.tree) {
            bail!("the server has a tree at {} already", tree.tree);
        }
        if let Some(why) = taken(&source.dir, &tree.tree, ground) {
            bail!("{} cannot be made on the server: {why}", tree.tree);
        }
    }
    if let Some(bundle) = bundle {
        // Objects only; the branches move below, each only from where the
        // laptop saw it.
        run(git_in(&source.dir)
            .args(["bundle", "unbundle", "--end-of-options"])
            .arg(bundle))?;
    }

    // Where each branch will be once the moves are made, checked whole
    // before anything moves.
    let handed: BTreeSet<&str> = trees
        .iter()
        .map(|tree| tree.tree.as_str())
        .chain(made.iter().map(|tree| tree.tree.as_str()))
        .collect();
    let worktrees = laptop::worktrees(&source.dir)?;
    let elsewhere = |branch: &str| {
        worktrees.iter().find(|tree| {
            tree.branch.as_deref() == Some(branch)
                && !tree.path.to_str().is_some_and(|path| handed.contains(path))
        })
    };
    let mut tips: BTreeMap<String, String> = branches(&source.dir)?
        .into_iter()
        .map(|branch| (branch.name, branch.oid))
        .collect();
    let mut updates = String::new();
    for moved in moves {
        let Some(branch) = moved.name.strip_prefix("refs/heads/") else {
            bail!("{} is not a branch", moved.name);
        };
        if let Some(other) = elsewhere(branch) {
            bail!(
                "{branch} is checked out at {} on the server, which is not handed back",
                other.path.display()
            );
        }
        let made_here = zero(&moved.from);
        if made_here {
            // Made on the laptop: made here only where no branch of its
            // name is, which `update-ref` checks again as it makes it.
            if tips.contains_key(branch) {
                bail!("the server has a branch {branch} too, made since this laptop compared");
            }
        } else if tips.get(branch) != Some(&moved.from) {
            bail!("{branch} moved on the server since this laptop compared it");
        }
        if commit(&source.dir, &moved.to).as_deref() != Some(moved.to.as_str()) {
            bail!("the server lacks {}, which {branch} moves to", moved.to);
        }
        // Only a tree's own commits on the server, which its saved state
        // keeps, may be left behind.
        let kept = trees.iter().zip(&before).any(|(tree, (head, on))| {
            tree.save && on.as_deref() == Some(branch) && *head == moved.from
        });
        if !made_here && !kept && !ancestor(&source.dir, &moved.from, &moved.to)? {
            bail!("moving {branch} on the server would lose commits made there");
        }
        updates.push_str(&format!(
            "update {} {} {}\n",
            moved.name, moved.to, moved.from
        ));
        tips.insert(branch.to_owned(), moved.to.clone());
    }
    let wanted = trees
        .iter()
        .map(|tree| (&tree.tree, &tree.head, &tree.branch))
        .chain(
            made.iter()
                .map(|tree| (&tree.tree, &tree.head, &tree.branch)),
        );
    // A tree made goes on a branch no tree has checked out, one handed back
    // included, as git would let `--force` put it on one.
    let mut made_on = BTreeSet::new();
    for tree in made {
        let Some(branch) = &tree.branch else {
            continue;
        };
        if let Some(other) = worktrees
            .iter()
            .find(|wt| wt.branch.as_ref() == Some(branch))
        {
            bail!(
                "{branch}, which {} would be made on, is checked out at {} on the server",
                tree.tree,
                other.path.display()
            );
        }
        if let Some(other) = trees
            .iter()
            .find(|other| other.branch.as_ref() == Some(branch))
        {
            bail!(
                "{branch}, which {} would be made on, is where {} goes",
                tree.tree,
                other.tree
            );
        }
        if !made_on.insert(branch) {
            bail!("more than one tree would be made on {branch}");
        }
    }
    for (tree, head, on) in wanted {
        match on {
            Some(branch) => {
                if tips.get(branch) != Some(head) {
                    bail!(
                        "{tree} would be on {branch} at {head}, but {branch} is at {} on the server",
                        tips.get(branch).map_or("nothing", String::as_str)
                    );
                }
                if let Some(other) = elsewhere(branch) {
                    bail!(
                        "{branch} is checked out at {} on the server, which is not handed back",
                        other.path.display()
                    );
                }
            }
            None => {
                if commit(&source.dir, head).as_deref() != Some(head.as_str()) {
                    bail!("the server lacks {head}, where {tree} would be");
                }
            }
        }
    }
    // Before anything changes, so a return that fails puts back each file
    // it wrote in the folders of a tree it made.
    let befores = snapshot(repo, made, templates)?;

    let mut saved = Vec::new();
    for tree in trees.iter().filter(|tree| tree.save) {
        let root = Path::new(&tree.tree);
        let name = super::save_state(root, "the server", at)?;
        let mut lines = vec![format!(
            "the server's version is kept as {name} in its repository; see it there with git -C {} show {name}",
            tree.tree
        )];
        let files: Vec<(PathBuf, String)> = tree
            .aside
            .iter()
            .map(|path| in_folders(&tree.tree, path, templates))
            .collect::<Result<_>>()?;
        if let Some(dir) = super::aside(&files, &name)? {
            lines.push(format!(
                "the server's transcripts and run files that changed were copied to {} there",
                dir.display()
            ));
        }
        saved.push((tree.tree.clone(), lines));
    }
    if !updates.is_empty() {
        run_with(
            git_in(&source.dir).args(["update-ref", "--stdin"]),
            updates.as_bytes(),
        )?;
    }
    let mut making = Vec::new();
    let mut written = BTreeSet::new();
    // The tree pointed at its branch whose files are not yet written, and
    // where it was, so a branch made for it never goes while it names it.
    let mut pointed: Option<(&Path, (String, Option<String>))> = None;
    let landed = (|| -> Result<()> {
        for tree in made {
            making.push(make(&source.dir, tree, ground)?);
        }
        for (tree, before) in trees.iter().zip(before) {
            let root = Path::new(&tree.tree);
            pointed = Some((root, before.clone()));
            point(root, tree.branch.as_deref(), &tree.head)?;
            let after = (super::head_of(root)?, super::branch_of(root)?);
            if after.0 != tree.head {
                // Back as it was, so the tree is never left on the laptop's
                // branch at another commit.
                let _ = point(root, before.1.as_deref(), &before.0);
                bail!(
                    "{} is at {} on the server, not {}",
                    tree.tree,
                    after.0,
                    tree.head
                );
            }
            if after != before {
                // The index only: the laptop's working files follow.
                run(git()
                    .arg("-C")
                    .arg(root)
                    .args(["read-tree", "--reset", "HEAD"]))?;
            }
            written.extend(tree.branch.clone());
            pointed = None;
            write_held(repo, &tree.tree, templates)?;
        }
        made.iter()
            .try_for_each(|tree| write_held(repo, &tree.tree, templates))
    })();
    if let Err(err) = landed {
        unmake(&source.dir, &making);
        restore(&befores);
        if let Some((root, (head, on))) = pointed {
            let back = point(root, on.as_deref(), &head).and_then(|()| {
                run(git()
                    .arg("-C")
                    .arg(root)
                    .args(["read-tree", "--reset", "HEAD"]))
                .map(drop)
            });
            if let Err(back) = back {
                eprintln!(
                    "tether hub: could not put {} back after a handback failed: {back:#}",
                    root.display()
                );
            }
        }
        // Each branch goes back where it was, or goes when it was made,
        // unless a tree already written is on it, which has the laptop's
        // version now.
        let undo: String = moves
            .iter()
            .filter(|moved| {
                let branch = moved.name.strip_prefix("refs/heads/").unwrap_or_default();
                !written.contains(branch)
            })
            .map(|moved| {
                if zero(&moved.from) {
                    format!("delete {} {}\n", moved.name, moved.to)
                } else {
                    format!("update {} {} {}\n", moved.name, moved.from, moved.to)
                }
            })
            .collect();
        if !undo.is_empty()
            && let Err(undo) = run_with(
                git_in(&source.dir).args(["update-ref", "--stdin"]),
                undo.as_bytes(),
            )
        {
            eprintln!(
                "tether hub: could not put {repo}'s branches back after a handback failed: {undo:#}"
            );
        }
        return Err(err);
    }
    Ok(saved)
}

/// A tree made for a laptop, and what was made with it, so it can go
/// again.
struct Making {
    path: PathBuf,
    /// Whether an empty folder was there before, which is put back.
    empty: bool,
    /// The folders above it made for it, outermost first.
    parents: Vec<PathBuf>,
}

/// Makes `made` as a worktree of the repository at `dir`, at a path
/// [`taken`] finds free in `ground`, with each folder above it that is
/// missing.
fn make(dir: &Path, made: &Made, ground: &Ground) -> Result<Making> {
    let path = Path::new(&made.tree);
    // Again, just before git writes there, so what changed since the
    // checks is seen.
    if let Some(why) = taken(dir, &made.tree, ground) {
        bail!("{} cannot be made on the server: {why}", made.tree);
    }
    let root = ground
        .roots
        .iter()
        .find(|root| path.starts_with(root) && path != root.as_path())
        .with_context(|| format!("{} is outside the server's mirror roots", made.tree))?;
    // In place of this repository's own registration whose folder is gone
    // and which is not locked, which git otherwise refuses; never more, as
    // `--force` also lets git check out a branch another tree has.
    let stale = laptop::worktrees(dir)?
        .iter()
        .any(|tree| tree.path == path && !tree.locked)
        && fs::symlink_metadata(path).is_err_and(|err| err.kind() == ErrorKind::NotFound);
    let mut making = Making {
        path: path.to_path_buf(),
        empty: fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir()),
        parents: Vec::new(),
    };
    // Made here rather than by git, so each goes again with the tree.
    let mut at = root.clone();
    let below = path
        .parent()
        .and_then(|parent| parent.strip_prefix(root).ok());
    for part in below.into_iter().flat_map(Path::components) {
        at.push(part);
        match fs::create_dir(&at) {
            Ok(()) => making.parents.push(at.clone()),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => {
                unmake(dir, &[making]);
                return Err(err).with_context(|| format!("could not create {}", at.display()));
            }
        }
    }
    let mut add = git_in(dir);
    add.args(["worktree", "add", "--quiet"]);
    if stale {
        add.arg("--force");
    }
    match &made.branch {
        Some(branch) => add.args(["--end-of-options", &made.tree, branch]),
        None => add.args(["--detach", "--end-of-options", &made.tree, &made.head]),
    };
    let added = run(&mut add).and_then(|_| {
        let now = (super::head_of(path)?, super::branch_of(path)?);
        if now != (made.head.clone(), made.branch.clone()) {
            bail!("{} was made at {}, not {}", made.tree, now.0, made.head);
        }
        Ok(())
    });
    if let Err(err) = added {
        unmake(dir, &[making]);
        return Err(err);
    }
    Ok(making)
}

/// Removes each tree in `making` from the repository at `dir`, and each
/// folder made for it, putting back an empty folder that was there.
fn unmake(dir: &Path, making: &[Making]) {
    let registered = laptop::worktrees(dir).unwrap_or_default();
    for tree in making.iter().rev() {
        if registered.iter().any(|wt| wt.path == tree.path) {
            let mut remove = git_in(dir);
            remove
                .args(["worktree", "remove", "--force"])
                .arg(&tree.path);
            if let Err(err) = run(&mut remove) {
                eprintln!(
                    "tether hub: could not remove {}, made for a handback that failed: {err:#}",
                    tree.path.display()
                );
            }
        }
        if tree.empty {
            let _ = fs::create_dir(&tree.path);
        }
        for parent in tree.parents.iter().rev() {
            let _ = fs::remove_dir(parent);
        }
    }
}

/// A file in a folder of a tree made for a laptop, as it was before the
/// changes held for it were written, so a return that fails puts it back.
struct Before {
    file: PathBuf,
    was: Was,
    /// The folders above it that were missing, innermost first.
    missing: Vec<PathBuf>,
}

/// What was at a file's path before a return wrote it.
enum Was {
    Nothing,
    /// A file, copied to this path.
    File(PathBuf),
    /// A link, to this target.
    Link(PathBuf),
    /// Anything else, which no change writes over, so it is left as it is.
    Other,
}

/// How each file the changes held for `made`, trees of `repo`, touch in
/// their folders stands now, a file's copy kept with what is held.
fn snapshot(repo: &str, made: &[Made], templates: &[String]) -> Result<Vec<Before>> {
    let mut touched = BTreeSet::new();
    for tree in made {
        for held in held_changes(repo, &tree.tree)? {
            let Held::Folder { folder, changes } = held else {
                continue;
            };
            let (root, _) = in_folders(&tree.tree, &folder, templates)?;
            for change in &changes {
                let (Change::File { path, .. }
                | Change::Link { path, .. }
                | Change::Removed { path }
                | Change::Append { path, .. }) = change;
                touched.insert(laptop::inside(&root, path)?.0);
            }
        }
    }
    let aside = held(repo)?.join("before");
    let mut befores = Vec::new();
    for (n, file) in touched.into_iter().enumerate() {
        let mut missing = Vec::new();
        let mut at = file.parent();
        while let Some(dir) = at
            && fs::symlink_metadata(dir).is_err()
        {
            missing.push(dir.to_path_buf());
            at = dir.parent();
        }
        let was = match fs::symlink_metadata(&file) {
            Err(err) if err.kind() == ErrorKind::NotFound => Was::Nothing,
            Err(err) => {
                return Err(err).with_context(|| format!("could not look at {}", file.display()));
            }
            Ok(meta) if meta.file_type().is_symlink() => Was::Link(fs::read_link(&file)?),
            Ok(meta) if meta.is_file() => {
                fs::create_dir_all(&aside)
                    .with_context(|| format!("could not create {}", aside.display()))?;
                let copy = aside.join(format!("{n:08}"));
                fs::copy(&file, &copy)
                    .with_context(|| format!("could not copy {}", file.display()))?;
                Was::File(copy)
            }
            Ok(_) => Was::Other,
        };
        befores.push(Before { file, was, missing });
    }
    Ok(befores)
}

/// Puts each file in `befores` back as it was, and removes each folder
/// made above one.
fn restore(befores: &[Before]) {
    for before in befores {
        if matches!(before.was, Was::Other) {
            continue;
        }
        let file = &before.file;
        let put = match fs::remove_file(file) {
            Err(err) if err.kind() != ErrorKind::NotFound => Err(err),
            _ => match &before.was {
                Was::File(copy) => fs::copy(copy, file).map(drop),
                Was::Link(target) => std::os::unix::fs::symlink(target, file),
                Was::Nothing | Was::Other => Ok(()),
            },
        };
        if let Err(err) = put {
            eprintln!(
                "tether hub: could not put {} back after a handback failed: {err}",
                file.display()
            );
        }
    }
    // Innermost first, each only once empty.
    let mut missing: Vec<&PathBuf> = befores.iter().flat_map(|b| &b.missing).collect();
    missing.sort_by_key(|dir| std::cmp::Reverse(dir.components().count()));
    missing.dedup();
    for dir in missing {
        let _ = fs::remove_dir(dir);
    }
}

/// The folder of the tree at `tree` that `path` is in, of those this
/// server's `templates` name, and its path in it; failing for any other.
pub fn in_folders(tree: &str, path: &str, templates: &[String]) -> Result<(PathBuf, String)> {
    templates
        .iter()
        .map(|template| super::folder(template, tree))
        .find_map(|folder| {
            let rel = Path::new(path).strip_prefix(&folder).ok()?.to_str()?;
            Some((folder.clone(), rel.to_owned()))
        })
        .with_context(|| format!("{path} is not in one of {tree}'s folders on the server"))
}
