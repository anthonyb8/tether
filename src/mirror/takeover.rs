//! `tether takeover`: on the laptop, while the server is down, makes this
//! laptop the writer of every tree the mirror holds here, so the server's
//! copy is never written over what is done here next, and lists each tree
//! with how fresh it is and the Claude sessions to carry on with.
//!
//! What it takes over is kept in tether's state directory, so a takeover
//! outlasts `tether connect` and a reboot. For each tree it also keeps how
//! the tree stood then, a baseline that handing the tree back compares with
//! the server's to tell whether either side changed since.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::laptop::{self, Made};
use super::{Settings, git, git_in, run};
use crate::protocol::{Ack, Request, Writing};
use crate::state;

/// What a `tether connect` not linked to the server answers a takeover,
/// which the next join tells the hub of instead.
pub(super) const NOT_LINKED: &str = "not connected to the server";

/// How many of a tree's sessions are listed, newest first.
const SESSIONS: usize = 5;

/// How much of a session's title is shown.
const TITLE: usize = 60;

/// Every tree this laptop has taken over.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Takeover {
    /// Each tree, by its path.
    pub trees: BTreeMap<String, Taken>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Taken {
    /// The server's git directory for the tree's repository.
    pub repo: String,
    /// When it was taken over, in seconds since the Unix epoch, which
    /// handing the tree back (ANB-188) reads to tell what changed on the
    /// server since.
    pub at: u64,
    /// When this laptop was last in touch with the server before then.
    pub last_contact: Option<u64>,
    /// Whether it may have lacked some of the server's last changes then,
    /// as it had not caught up since the laptop last joined, a catch-up of
    /// it was cut off, or a bundle of its repository was.
    pub behind: bool,
    pub baseline: Baseline,
}

/// A tree as it stood when it was taken over.
#[derive(Debug, Serialize, Deserialize)]
pub struct Baseline {
    /// The commit HEAD named.
    pub head: String,
    /// The branch it was on, `None` for a detached HEAD.
    pub branch: Option<String>,
    /// The git tree of every working file git does not ignore, as `git add
    /// -A` into an empty index and `git write-tree` make it, so the same
    /// files give the same id on either machine.
    pub tree: String,
    /// Each of the tree's folders outside it that was there, such as its
    /// Claude transcripts.
    pub folders: Vec<Folder>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Folder {
    pub folder: String,
    pub files: Vec<File>,
}

/// A file in a folder, by its path in it.
#[derive(Debug, Serialize, Deserialize)]
pub struct File {
    pub path: String,
    pub len: u64,
    /// The BLAKE3 hash of all of its bytes, as hex.
    pub hash: String,
}

impl Takeover {
    pub fn has_tree(&self, tree: &str) -> bool {
        self.trees.contains_key(tree)
    }

    /// Whether a tree of the repository whose git directory on the server
    /// is `repo` is taken over, so the repository's branches are this
    /// laptop's to move.
    pub fn has_repo(&self, repo: &str) -> bool {
        self.trees.values().any(|taken| taken.repo == repo)
    }

    pub fn writing(&self) -> Vec<Writing> {
        self.trees
            .iter()
            .map(|(tree, taken)| Writing {
                repo: taken.repo.clone(),
                tree: tree.clone(),
            })
            .collect()
    }
}

fn path() -> Result<PathBuf> {
    Ok(laptop::data_dir()?.join("takeover.json"))
}

/// Every tree taken over. A record that cannot be read fails rather than
/// reading as none, so the server's changes are never written over a tree
/// this laptop may be in charge of.
pub fn load() -> Result<Takeover> {
    laptop::read_json(&path()?)
}

/// A tree the mirror holds here.
struct Mirrored {
    repo: String,
    path: String,
    branch: Option<String>,
    oid: String,
}

/// Every tree tether made here, from each repository the mirror holds.
fn mirrored() -> Result<Vec<Mirrored>> {
    let repos = laptop::repos_dir()?;
    let entries = match fs::read_dir(&repos) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        result => result.with_context(|| format!("could not read {}", repos.display()))?,
    };
    let mut trees = Vec::new();
    for entry in entries.flatten() {
        let dir = entry.path();
        // A copy half made, which has no trees yet.
        let Ok(repo) = run(git_in(&dir).args(["config", "tether.source"])) else {
            continue;
        };
        for tree in laptop::worktrees(&dir)? {
            if !matches!(laptop::made_by(&tree.path)?, Made::Copy(copy) if copy == dir) {
                continue;
            }
            let Some(path) = tree.path.to_str() else {
                continue;
            };
            trees.push(Mirrored {
                repo: repo.trim_end().to_owned(),
                path: path.to_owned(),
                branch: tree.branch,
                oid: tree.oid,
            });
        }
    }
    trees.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(trees)
}

/// `tether takeover`: takes over every mirrored tree not taken over yet,
/// unless the server is still reachable and `force` is unset, then lists
/// every tree taken over.
pub fn takeover(force: bool) -> Result<()> {
    if !Settings::load()?.enabled {
        bail!("{}", laptop::OFF);
    }
    let record = load()?;
    let trees = mirrored()?;
    let untaken = |record: &Takeover| -> usize {
        trees
            .iter()
            .filter(|tree| !record.has_tree(&tree.path))
            .count()
    };
    if untaken(&record) == 0 && record.trees.is_empty() {
        bail!("this laptop holds no mirrored trees to take over");
    }
    if untaken(&record) == 0 {
        print(&record, &trees, 0);
        return Ok(());
    }
    if !force && let Some(why) = server_up()? {
        bail!(
            "the server is still reachable: {why}. Take over only while it is down, or the two go on apart; a server that just went down can read as up for 30 s. Pass --force to take over all the same"
        );
    }
    let (record, new) = {
        // Read again under the lock, as another takeover may have taken
        // trees over while the server was asked.
        let _turn = laptop::take_turn(true)?;
        let mut record = load()?;
        let new: Vec<&Mirrored> = trees
            .iter()
            .filter(|tree| !record.has_tree(&tree.path))
            .collect();
        let last_contact = state::last_contact();
        let (caught_up, catching_up) = (laptop::times()?, laptop::catching_up()?);
        let at = state::now();
        for tree in &new {
            let behind = catching_up.contains(&tree.path)
                || !caught_up.contains_key(&tree.path)
                || laptop::spool_path(&tree.repo)?.exists();
            let baseline = baseline(tree)
                .with_context(|| format!("could not record how {} stands", tree.path))?;
            record.trees.insert(
                tree.path.clone(),
                Taken {
                    repo: tree.repo.clone(),
                    at,
                    last_contact,
                    behind,
                    baseline,
                },
            );
        }
        if !new.is_empty() {
            laptop::write_json(&path()?, &record)?;
        }
        (record, new.len())
    };
    if new > 0 {
        tell_hub(&record);
    }
    print(&record, &trees, new);
    Ok(())
}

/// Tells the hub through a running `tether connect` that is linked to it,
/// as after `--force`, so it stops sending these trees now rather than when
/// the laptop next joins, which tells it all the same; with none linked,
/// there is nothing to tell.
fn tell_hub(record: &Takeover) {
    let request = Request::MirrorWriting {
        writing: record.writing(),
    };
    match super::ask_connect(&request) {
        Ok(Some(Ack { error: None, .. })) | Ok(None) => {}
        Ok(Some(Ack {
            error: Some(reason),
            ..
        })) if reason == NOT_LINKED => {}
        Ok(Some(Ack {
            error: Some(reason),
            ..
        })) => eprintln!(
            "tether: the server was not told of the takeover until the laptop next joins it: {reason}"
        ),
        Err(err) => eprintln!(
            "tether: the server was not told of the takeover until the laptop next joins it: {err:#}"
        ),
    }
}

/// Why the server looks reachable, `None` when it does not: `tether
/// connect` says it is connected, or else it answers ssh. A laptop that is
/// offline itself reaches nothing, which counts as the server being down.
fn server_up() -> Result<Option<String>> {
    let host = match state::read() {
        Some(state) if state.connected_since.is_some() => {
            return Ok(Some(format!(
                "tether connect is connected to {}",
                state.host
            )));
        }
        Some(state) => state.host,
        None => crate::config::Settings::load(None)?.host,
    };
    Ok(crate::connect::answers(&host).then(|| format!("{host} answers ssh")))
}

/// How `tree` stands now.
fn baseline(tree: &Mirrored) -> Result<Baseline> {
    let root = Path::new(&tree.path);
    // An index of its own, so the tree's own is left as it is.
    let index = laptop::data_dir()?.join(format!("baseline-{}.index", std::process::id()));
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
    let mut folders = Vec::new();
    for template in Settings::load()?.folders {
        let folder = super::folder(&template, &tree.path);
        if let Some(kept) = laptop::kept(&folder, true)? {
            folders.push(Folder {
                folder: folder.to_string_lossy().into_owned(),
                files: kept
                    .into_iter()
                    .map(|kept| File {
                        path: kept.path,
                        len: kept.len,
                        hash: crate::protocol::hex(&kept.hash),
                    })
                    .collect(),
            });
        }
    }
    Ok(Baseline {
        head: tree.oid.clone(),
        branch: tree.branch.clone(),
        tree: written?.trim_end().to_owned(),
        folders,
    })
}

/// Lists each tree taken over: how fresh it was, and its Claude sessions.
fn print(record: &Takeover, mirrored: &[Mirrored], new: usize) {
    let taken = record.trees.len();
    let trees = |n: usize| {
        if n == 1 {
            "1 tree".into()
        } else {
            format!("{n} trees")
        }
    };
    match new {
        0 => println!("this laptop has already taken over {}", trees(taken)),
        n if n == taken => println!("this laptop has taken over {}", trees(n)),
        n => println!(
            "this laptop has taken over {}, and {} before",
            trees(n),
            trees(taken - n)
        ),
    }
    println!("the server's changes are not applied to them here until they are handed back");
    let now = state::now();
    match record
        .trees
        .values()
        .filter_map(|taken| taken.last_contact)
        .max()
    {
        Some(at) => println!(
            "last in touch with the server: {}",
            super::ago(now.saturating_sub(at))
        ),
        None => println!("last in touch with the server: not recorded on this laptop"),
    }
    let template = Settings::load()
        .ok()
        .and_then(|settings| settings.folders.into_iter().next());
    for (path, taken) in &record.trees {
        println!();
        let shown = printable(path);
        let Some(tree) = mirrored.iter().find(|tree| tree.path == *path) else {
            println!("{shown}: no longer on this laptop");
            continue;
        };
        match &tree.branch {
            Some(branch) => println!("{shown}, on {}", printable(branch)),
            None => println!("{shown}, detached"),
        }
        if taken.behind {
            println!(
                "  not fully caught up when the link dropped, so the server's last changes may be missing"
            );
        }
        let Some(template) = &template else {
            continue;
        };
        let folder = super::folder(template, path);
        // Claude records a detached HEAD's branch as `HEAD`.
        let branch = tree.branch.as_deref().unwrap_or("HEAD");
        let sessions = sessions(&folder, branch);
        if sessions.is_empty() {
            println!("  no Claude sessions on this branch");
            continue;
        }
        println!("  in the tree, carry on with:");
        for session in sessions.iter().take(SESSIONS) {
            println!(
                "    claude --resume {}   # {}, {}",
                session.id,
                session.title,
                super::ago(now.saturating_sub(session.modified))
            );
        }
        if sessions.len() > SESSIONS {
            println!("    and {} older", sessions.len() - SESSIONS);
        }
    }
    println!();
    println!("to run the app, `keel stack up` in its tree");
}

/// A Claude session of a tree, as its transcript in the tree's folder has
/// it.
struct Session {
    id: String,
    title: String,
    /// When its transcript last changed, in seconds since the Unix epoch.
    modified: u64,
}

/// A line of a transcript, as far as a session's branch and title go.
#[derive(Deserialize)]
struct Line {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(rename = "gitBranch")]
    git_branch: Option<String>,
    #[serde(rename = "customTitle")]
    custom_title: Option<String>,
    #[serde(rename = "isMeta", default)]
    is_meta: bool,
    message: Option<Message>,
}

#[derive(Deserialize)]
struct Message {
    content: Option<Content>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Parts(Vec<Part>),
}

#[derive(Deserialize)]
struct Part {
    #[serde(rename = "type")]
    kind: Option<String>,
    text: Option<String>,
}

impl Content {
    fn text(&self) -> Option<&str> {
        match self {
            Content::Text(text) => Some(text),
            Content::Parts(parts) => parts
                .iter()
                .find(|part| part.kind.as_deref() == Some("text"))
                .and_then(|part| part.text.as_deref()),
        }
    }
}

/// The sessions in `folder` last on `branch` with a message in them,
/// newest first.
fn sessions(folder: &Path, branch: &str) -> Vec<Session> {
    let Ok(entries) = fs::read_dir(folder) else {
        return Vec::new();
    };
    let mut sessions: Vec<Session> = entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            let id = path
                .file_name()?
                .to_str()?
                .strip_suffix(".jsonl")?
                .to_owned();
            // Printed for the user to run, so only a name Claude would give
            // a session, which nothing in it can turn into another command.
            let plain = !id.is_empty()
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
            if !plain {
                return None;
            }
            // Never through a link, which could lead out of the folder.
            let meta = fs::symlink_metadata(&path).ok()?;
            if !meta.is_file() {
                return None;
            }
            let modified = meta
                .modified()
                .ok()?
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_secs();
            let read = read_session(&path)?;
            if read.branch.as_deref() != Some(branch) {
                return None;
            }
            let title = custom_title(&folder.join(&id))
                .or(read.custom_title)
                .or(read.prompt)
                .unwrap_or_default();
            Some(Session {
                id,
                title: short(&title),
                modified,
            })
        })
        .collect();
    sessions.sort_by(|a, b| b.modified.cmp(&a.modified).then(a.id.cmp(&b.id)));
    sessions
}

/// What a transcript says of its session.
struct Read {
    /// The branch its last line that names one names.
    branch: Option<String>,
    custom_title: Option<String>,
    /// The first thing typed in it.
    prompt: Option<String>,
}

/// What the transcript at `path` says, `None` when it has no message.
fn read_session(path: &Path) -> Option<Read> {
    let file = fs::File::open(path).ok()?;
    let mut read = Read {
        branch: None,
        custom_title: None,
        prompt: None,
    };
    let mut messages = false;
    // A line that is not JSON, or not the shape above, is skipped, as one
    // still being written is.
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        let Ok(line) = serde_json::from_str::<Line>(&line) else {
            continue;
        };
        if let Some(branch) = line.git_branch {
            read.branch = Some(branch);
        }
        match line.kind.as_deref() {
            Some("custom-title") => read.custom_title = line.custom_title.or(read.custom_title),
            Some("assistant") => messages = true,
            Some("user") => {
                messages = true;
                // Not a command's or a hook's wrapper, which Claude marks
                // as meta or wraps in a tag.
                if read.prompt.is_none() && !line.is_meta {
                    read.prompt = line
                        .message
                        .and_then(|message| message.content)
                        .and_then(|content| content.text().map(str::trim).map(str::to_owned))
                        .filter(|text| !text.is_empty() && !text.starts_with('<'));
                }
            }
            _ => {}
        }
    }
    messages.then_some(read)
}

/// The title a session was given by name, which Claude keeps beside its
/// transcript.
fn custom_title(dir: &Path) -> Option<String> {
    #[derive(Deserialize)]
    struct Titled {
        #[serde(rename = "customTitle")]
        custom_title: String,
    }
    let text = fs::read_to_string(dir.join("custom-title.json")).ok()?;
    let titled: Titled = serde_json::from_str(&text).ok()?;
    Some(titled.custom_title)
}

/// `text` without control characters, such as the escape that starts a
/// terminal's commands, so a title or path from the server's files cannot
/// drive the terminal it is printed in.
fn printable(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).collect()
}

/// `text` on one line, cut to [`TITLE`] characters.
fn short(text: &str) -> String {
    let line = text
        .split_whitespace()
        .map(printable)
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if line.is_empty() {
        return "untitled".into();
    }
    if line.chars().count() <= TITLE {
        return line;
    }
    let cut: String = line.chars().take(TITLE - 3).collect();
    format!("{}...", cut.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_title_is_one_line_cut_to_fit() {
        assert_eq!(short("  fix\n the   login "), "fix the login");
        assert_eq!(short(""), "untitled");
        let long = "word ".repeat(30);
        let cut = short(&long);
        assert!(
            cut.ends_with("...") && cut.chars().count() <= TITLE,
            "{cut}"
        );
    }
}
