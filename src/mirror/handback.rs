//! `tether handback`: on the laptop, once the server is back, hands each
//! tree taken over back to it, so the server is the writer again and the
//! mirror carries on from there.
//!
//! It runs inside `tether connect`, which holds the link to the server; the
//! command asks it on its socket, and fails when it is not linked rather
//! than starting a link of its own. For each tree, the laptop reads how it
//! stands here once, as nothing watches it while the laptop writes it, and
//! the hub says how it stands on the server; each is compared with how it
//! stood at the takeover:
//!
//! - changed only here, its commits cross as a bundle, each file `git
//!   diff-tree` names between how it stood and how it stands here crosses
//!   whole, as do its folders' files, and last the server, holding them
//!   all, moves its branch and HEAD and writes them in;
//! - changed only on the server, or on neither, nothing crosses;
//! - changed on both, it stays here, named with what differs, unless
//!   `--keep` picks a side, whose loser is first saved as a commit under
//!   `refs/tether/kept/` and its folders' changed files copied aside; this
//!   laptop's are removed only once the server writes the tree again.
//!
//! A tree made here, any worktree of the copy at a path the server lacks,
//! is made there as a worktree of the server's repository, on its branch
//! or detached, and its files that differ from HEAD and its folders' files
//! cross whole; a branch made here is made there where the server has none
//! of its name. Those go only with every tree of their repository, as the
//! mirror removes any tree or branch the server lacks once the repository
//! is the server's again: when one tree stays here, or a path is taken on
//! the server, every tree of the repository stays.
//!
//! A tree a process on the server still works in stays here. Once every
//! tree handed back has landed, the laptop clears them from its takeover
//! and tells the hub, which writes them from then and catches the laptop's
//! copies up.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result, bail};

use super::laptop;
use super::takeover::{self, Baseline, Folder, Taken};
use super::{BATCH, CHUNK, PIECE, Settings, ancestor, git_in, run, run_with};
use crate::link::{Failed, Link};
use crate::protocol::{
    Ack, Blob, Change, Entry, Handed, Hash, Holding, Keep, Kept, Made, Move, Ref, Request,
    Returning, Since, Stood, Tip,
};
use crate::state;

/// What a `tether connect` not linked to the server answers a handback.
pub(super) const NOT_LINKED: &str = "tether connect is not connected to the server, and handing back needs it; it connects again on its own once the server answers, so run tether handback then";

/// How long before the laptop last heard from the server a change made
/// there counts as one it may not have seen, for clocks that differ.
const SLACK: u64 = 60;

/// How many changed files a conflict names before it says how many more.
const NAMED: usize = 8;

/// `tether handback`: asks the `tether connect` running here to hand every
/// tree taken over back to the server, and says what became of each.
pub fn handback(keep: Option<Keep>) -> Result<()> {
    if !Settings::load()?.enabled {
        bail!("{}", laptop::OFF);
    }
    if takeover::load()?.trees.is_empty() {
        bail!("this laptop has taken no trees over, so there is nothing to hand back");
    }
    let Some(ack) = super::ask_connect(&Request::MirrorHandback { keep })? else {
        bail!(
            "tether connect is not running on this laptop, and handing back goes over its link to the server; start it with tether connect"
        );
    };
    if let Some(reason) = ack.error {
        bail!("{reason}");
    }
    print(
        &ack.handback
            .map(|handback| handback.handed)
            .unwrap_or_default(),
    )
}

/// Says what became of each tree, failing when any is still this laptop's.
fn print(handed: &[Handed]) -> Result<()> {
    let printable = takeover::printable;
    for tree in handed {
        match &tree.left {
            None => println!("{}: handed back", printable(&tree.tree)),
            Some(why) => println!(
                "{}: still this laptop's: {}",
                printable(&tree.tree),
                printable(why)
            ),
        }
        for line in &tree.saved {
            println!("  {}", printable(line));
        }
    }
    let left = handed.iter().filter(|tree| tree.left.is_some()).count();
    let back = handed.len() - left;
    let trees = |n: usize| {
        if n == 1 {
            "1 tree".to_owned()
        } else {
            format!("{n} trees")
        }
    };
    if back > 0 {
        println!(
            "the server writes {} again, and the mirror carries on from there",
            trees(back)
        );
    }
    if left > 0 {
        bail!(
            "{} still this laptop's; it writes nothing of the server's to them",
            if left == 1 {
                "1 tree is".to_owned()
            } else {
                format!("{left} trees are")
            }
        );
    }
    Ok(())
}

/// A tree as it stands, on either machine.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Now {
    head: String,
    branch: Option<String>,
    /// The git tree of its working files git does not ignore.
    files: String,
    /// Each file in its folders, by its folder and its path in it.
    folders: Files,
}

/// Files in a tree's folders, by folder and path, with their lengths and
/// the hashes of all their bytes.
type Files = BTreeMap<(String, String), (u64, Hash)>;

fn files(holdings: &[Holding]) -> Files {
    holdings
        .iter()
        .flat_map(|holding| {
            holding.files.iter().map(|file| {
                (
                    (holding.folder.clone(), file.path.clone()),
                    (file.len, file.hash),
                )
            })
        })
        .collect()
}

impl Now {
    /// How the tree at `tree` stands on this laptop.
    fn here(tree: &str, settings: &Settings) -> Result<Now> {
        let root = Path::new(tree);
        let mut folders = Vec::new();
        for template in &settings.folders {
            let folder = super::folder(template, tree);
            if let Some(files) = laptop::kept(&folder, true)? {
                folders.push(Holding {
                    folder: folder.to_string_lossy().into_owned(),
                    files,
                });
            }
        }
        Ok(Now {
            head: super::head_of(root)?,
            branch: super::branch_of(root)?,
            files: super::working_tree(root)?,
            folders: files(&folders),
        })
    }

    /// How a tree stands on the server, as the hub said.
    fn there(stood: &Stood) -> Now {
        Now {
            head: stood.head.clone(),
            branch: stood.branch.clone(),
            files: stood.files.clone(),
            folders: files(&stood.folders),
        }
    }

    /// How a tree stood when it was taken over.
    fn then(taken: &Taken) -> Now {
        let baseline = &taken.baseline;
        Now {
            head: baseline.head.clone(),
            branch: baseline.branch.clone(),
            files: baseline.tree.clone(),
            folders: baseline
                .folders
                .iter()
                .flat_map(|folder| {
                    folder.files.iter().map(|file| {
                        (
                            (folder.folder.clone(), file.path.clone()),
                            (file.len, super::unhex(&file.hash).unwrap_or_default()),
                        )
                    })
                })
                .collect(),
        }
    }
}

/// What becomes of a tree.
enum Fate {
    /// The server has it back once the flip is made: as this laptop has it
    /// now, which is checked again just before.
    Back(Box<Now>),
    /// Still this laptop's, and why.
    Left(String),
    /// Its version here goes to the server, which first saves its own when
    /// `save` is set.
    Send { now: Box<Now>, save: bool },
    /// Still this laptop's, as it did not land on the server, and why;
    /// nothing is handed back until it does.
    Failed(String),
}

/// What became of a tree, and where a losing version was saved.
struct Outcome {
    fate: Fate,
    saved: Vec<String>,
    /// Files in its folders, by folder and path, removed once it is the
    /// server's again, so the server's come back whole: this laptop's
    /// version, saved, that the server's wins over.
    remove: Vec<(String, String)>,
}

impl Outcome {
    fn left(why: impl Into<String>) -> Outcome {
        Outcome {
            fate: Fate::Left(why.into()),
            saved: Vec::new(),
            remove: Vec::new(),
        }
    }
}

/// Sends `request` to the hub, failing with its reason.
fn ask(link: &Link, request: Request) -> Result<Ack> {
    let ack = match link.request(request) {
        Ok(ack) => ack,
        Err(Failed::NoAnswer) => bail!("the server did not answer"),
        Err(Failed::Closed) => bail!("the link to the server dropped"),
        Err(Failed::TooLarge) => bail!("a request was too large to send"),
    };
    match ack.error {
        Some(reason) => bail!("the server said: {reason}"),
        None => Ok(ack),
    }
}

/// Hands every tree taken over back to the server over `link`, as `tether
/// connect` does for `tether handback`, `keep` picking the side whose
/// version wins in a tree changed on both; returns what became of each.
pub(super) fn hand_back(link: &Link, keep: Option<Keep>) -> Result<Vec<Handed>> {
    let record = takeover::load()?;
    let settings = Settings::load()?;
    let mut repos: BTreeMap<&str, Vec<(&str, &Taken)>> = BTreeMap::new();
    for (tree, taken) in &record.trees {
        repos
            .entry(taken.repo.as_str())
            .or_default()
            .push((tree.as_str(), taken));
    }
    let mut outcomes: BTreeMap<String, Outcome> = BTreeMap::new();
    for (repo, trees) in repos {
        let handed = hand_repo(link, repo, &trees, keep, &settings);
        match handed {
            Ok(handed) => outcomes.extend(handed),
            Err(err) => {
                let why = format!("{err:#}");
                for (tree, _) in trees {
                    outcomes.insert(tree.to_owned(), Outcome::left(why.clone()));
                }
            }
        }
    }
    // The writer flips back only once every tree handed back has landed,
    // and stands here as it did when it was sent, so a tree changed here
    // meanwhile is not caught up over.
    let mut landed = true;
    for (tree, outcome) in &mut outcomes {
        let here = Now::here(tree, &settings).ok().map(|mut here| {
            for key in &outcome.remove {
                here.folders.remove(key);
            }
            here
        });
        if let Fate::Back(now) = &outcome.fate
            && here.as_ref() != Some(&**now)
        {
            outcome.fate = Fate::Left(
                "changed on this laptop during the handback; run tether handback again".into(),
            );
            landed = false;
        }
        if matches!(outcome.fate, Fate::Send { .. } | Fate::Failed(_)) {
            landed = false;
        }
    }
    let back: BTreeSet<String> = outcomes
        .iter()
        .filter(|(_, outcome)| matches!(outcome.fate, Fate::Back(_)))
        .map(|(tree, _)| tree.clone())
        .collect();
    if !landed {
        for tree in &back {
            if let Some(outcome) = outcomes.get_mut(tree) {
                outcome.fate = Fate::Left(
                    "on the server, but not handed back until every tree handed back has landed; run tether handback again"
                        .into(),
                );
            }
        }
    }
    let writing = {
        let _turn = laptop::take_turn(true)?;
        let mut record = takeover::load()?;
        if landed {
            record.trees.retain(|tree, _| !back.contains(tree));
            laptop::write_json(&takeover::path()?, &record)?;
            // Only now the server's are certain to come back in their
            // place; this laptop's are saved, and before the hub is told,
            // so its catch-up sends the server's whole.
            for tree in &back {
                for (folder, path) in &outcomes[tree].remove {
                    let (folder, rel) = (Path::new(folder), Path::new(path));
                    if super::through_link(folder, rel) {
                        continue;
                    }
                    if let Err(err) = fs::remove_file(folder.join(rel))
                        && err.kind() != ErrorKind::NotFound
                    {
                        eprintln!(
                            "tether: could not remove {}, so the server's version of it does not come back here: {err}",
                            folder.join(rel).display()
                        );
                    }
                }
            }
        }
        record.writing()
    };
    // Told even when nothing flipped, so the hub watches the trees it was
    // writing into again; when it is not told, it is when the laptop next
    // joins.
    if let Err(err) = ask(link, Request::MirrorWriting { writing }) {
        eprintln!(
            "tether: the server was not told of the handback until the laptop next joins it: {err:#}"
        );
    }
    Ok(outcomes
        .into_iter()
        .map(|(tree, outcome)| Handed {
            tree,
            left: match outcome.fate {
                Fate::Back(_) => None,
                Fate::Left(why) | Fate::Failed(why) => Some(why),
                Fate::Send { .. } => Some("did not land on the server".into()),
            },
            saved: outcome.saved,
        })
        .collect())
}

/// Hands back `trees`, those taken over of the repository whose git
/// directory on the server is `repo`, and the trees and branches of it
/// made here, and says what became of each tree.
fn hand_repo(
    link: &Link,
    repo: &str,
    trees: &[(&str, &Taken)],
    keep: Option<Keep>,
    settings: &Settings,
) -> Result<BTreeMap<String, Outcome>> {
    let copy = laptop::repo_dir(repo)?;
    let mut outcomes = BTreeMap::new();
    let mut here = BTreeMap::new();
    let mut since = Vec::new();
    for &(tree, taken) in trees {
        let read = laptop::ours(repo, tree).and_then(|()| {
            let now = Now::here(tree, settings)?;
            Ok((now, since_of(&copy, tree, taken)?))
        });
        match read {
            Ok((now, tree_since)) => {
                here.insert(tree, now);
                since.push(tree_since);
            }
            Err(err) => {
                outcomes.insert(tree.to_owned(), Outcome::left(format!("{err:#}")));
            }
        }
    }
    if here.is_empty() {
        return Ok(outcomes);
    }
    let ours = super::branches(&copy)?;
    // Each worktree of the copy whose folder is here, so the server names
    // those it lacks, which were made here; one whose folder is gone holds
    // nothing to lose. One whose path the link cannot carry keeps its
    // repository here, as the mirror would remove it once the server writes
    // the repository again.
    let mut worktrees = Vec::new();
    let mut uncarried = Vec::new();
    for tree in laptop::worktrees(&copy)? {
        if fs::symlink_metadata(&tree.path).is_err() {
            continue;
        }
        match tree.path.to_str() {
            Some(path) => worktrees.push(path.to_owned()),
            None => uncarried.push(format!(
                "the tree at {}, whose path is not UTF-8",
                tree.path.display()
            )),
        }
    }
    let ack = ask(
        link,
        Request::MirrorCompare {
            repo: repo.to_owned(),
            branches: ours
                .iter()
                .map(|branch| Ref {
                    name: format!("refs/heads/{}", branch.name),
                    oid: branch.oid.clone(),
                })
                .collect(),
            trees: since.clone(),
            made: worktrees,
        },
    )?;
    let compared = ack
        .handback
        .and_then(|handback| handback.compared)
        .context("the server did not say how its trees stand")?;
    let tips: BTreeMap<&str, &Tip> = compared
        .branches
        .iter()
        .map(|tip| (tip.name.as_str(), tip))
        .collect();

    // Trees made here, at paths the server lacks, even one taken over
    // that the server removed since: each is made there where its path is
    // free, and one whose path is taken there stays, named with what holds
    // it. A worktree the server does not name it has, so it is not made
    // here, and one not taken over is left alone.
    let mut made: BTreeMap<&str, Now> = BTreeMap::new();
    for place in &compared.made {
        let tree = place.tree.as_str();
        here.remove(tree);
        since.retain(|since| since.tree != tree);
        let outcome = match &place.taken {
            Some(why) => Outcome::left(format!(
                "made on this laptop, but the server's {tree} is taken: {why}; it stays with this laptop, as does the rest of its repository, until that is cleared"
            )),
            None => match laptop::ours(repo, tree).and_then(|()| Now::here(tree, settings)) {
                Ok(now) => {
                    made.insert(tree, now);
                    outcomes.remove(tree);
                    continue;
                }
                Err(err) => Outcome::left(format!(
                    "made on this laptop, but could not be read here: {err:#}"
                )),
            },
        };
        outcomes.insert(tree.to_owned(), outcome);
    }

    // What the mirror would remove once the repository is the server's
    // again: branches moved on both.
    let on_trees: BTreeSet<&str> = here
        .values()
        .chain(made.values())
        .filter_map(|now| now.branch.as_deref())
        .collect();
    let mut at_risk: Vec<String> = uncarried;
    let mut moves: BTreeMap<String, Move> = BTreeMap::new();
    let mut loose = BTreeSet::new();
    let mut new: Vec<String> = compared
        .made
        .iter()
        .map(|place| format!("the tree at {}", place.tree))
        .collect();
    for branch in &ours {
        let name = format!("refs/heads/{}", branch.name);
        let Some(tip) = tips.get(name.as_str()) else {
            // Made here: made on the server only where it has no branch of
            // its name, which an old value of zeros asks of it.
            new.push(format!("branch {}", branch.name));
            moves.insert(
                name.clone(),
                Move {
                    name,
                    from: "0".repeat(branch.oid.len()),
                    to: branch.oid.clone(),
                },
            );
            if !on_trees.contains(branch.name.as_str()) {
                loose.insert(branch.name.clone());
            }
            continue;
        };
        if tip.oid == branch.oid || tip.holds {
            continue;
        }
        if !ancestor(&copy, &tip.oid, &branch.oid)? {
            if !on_trees.contains(branch.name.as_str()) {
                at_risk.push(format!(
                    "branch {}, moved on the server and on this laptop",
                    branch.name
                ));
            }
            continue;
        }
        moves.insert(
            name.clone(),
            Move {
                name,
                from: tip.oid.clone(),
                to: branch.oid.clone(),
            },
        );
        if !on_trees.contains(branch.name.as_str()) {
            loose.insert(branch.name.clone());
        }
    }

    for (&tree, now) in &here {
        let taken = trees
            .iter()
            .find(|(path, _)| *path == tree)
            .map(|(_, taken)| *taken)
            .context("a tree went missing from the takeover")?;
        let Some(stood) = compared.trees.iter().find(|stood| stood.tree == tree) else {
            outcomes.insert(
                tree.to_owned(),
                Outcome::left("the server did not say how it stands"),
            );
            continue;
        };
        let outcome = decide(tree, now, stood, taken, keep, &tips, &mut moves)
            .unwrap_or_else(|err| Outcome::left(format!("{err:#}")));
        outcomes.insert(tree.to_owned(), outcome);
    }
    for (&tree, now) in &made {
        let outcome = match settle(tree, now, &tips, &moves) {
            Some(why) => Outcome::left(why),
            None => Outcome {
                fate: Fate::Send {
                    now: Box::new(now.clone()),
                    save: false,
                },
                saved: Vec::new(),
                remove: Vec::new(),
            },
        };
        outcomes.insert(tree.to_owned(), outcome);
    }

    // A branch moved here moves on the server only where no tree it is
    // checked out in there stays as it is.
    let sending: BTreeSet<&str> = outcomes
        .iter()
        .filter(|(_, outcome)| matches!(outcome.fate, Fate::Send { .. }))
        .map(|(tree, _)| tree.as_str())
        .collect();
    for branch in &loose {
        let name = format!("refs/heads/{branch}");
        let elsewhere = tips.get(name.as_str()).and_then(|tip| {
            tip.checked_out
                .iter()
                .find(|path| !sending.contains(path.as_str()))
        });
        if let Some(path) = elsewhere {
            at_risk.push(format!(
                "branch {branch}, moved on this laptop and checked out at {path} on the server"
            ));
            moves.remove(&name);
        }
    }
    // Moves of branches only trees that stay here are on wait for them.
    let wanted: BTreeSet<String> = loose
        .iter()
        .map(|branch| format!("refs/heads/{branch}"))
        .chain(outcomes.values().filter_map(|outcome| match &outcome.fate {
            Fate::Send { now, .. } => now.branch.as_ref().map(|b| format!("refs/heads/{b}")),
            _ => None,
        }))
        .collect();
    moves.retain(|name, _| wanted.contains(name));

    // What was made here goes only once no tree of its repository stays
    // here, as the repository is the server's again then, and the mirror
    // would remove a tree or branch made here that did not go; so until
    // then every tree of it stays, each that would have gone named with
    // what holds it.
    let staying: Vec<String> = outcomes
        .iter()
        .filter_map(|(tree, outcome)| match &outcome.fate {
            Fate::Left(why) => Some(format!("{tree} stays: {why}")),
            _ => None,
        })
        .chain(at_risk.iter().cloned())
        .collect();
    if !new.is_empty() && !staying.is_empty() {
        let why = format!(
            "its repository has {} made on this laptop, which go to the server only with every tree of it, and {}; run tether handback again once that is cleared",
            new.join(", "),
            staying.join("; ")
        );
        for outcome in outcomes.values_mut() {
            if !matches!(outcome.fate, Fate::Left(_)) {
                *outcome = Outcome::left(why.clone());
            }
        }
        return Ok(outcomes);
    }
    // Once no tree of it stays here, the repository is the server's again,
    // and a branch moved on both would go; so every tree of it stays.
    let stays = outcomes
        .values()
        .any(|outcome| matches!(outcome.fate, Fate::Left(_)));
    if !at_risk.is_empty() && !stays {
        let why = format!(
            "its repository has work on this laptop that handback cannot carry: {}; it stays with this laptop",
            at_risk.join(", ")
        );
        return Ok(trees
            .iter()
            .map(|(tree, _)| ((*tree).to_owned(), Outcome::left(why.clone())))
            .collect());
    }

    // Recorded as taken over before they cross, so a handback cut off once
    // the server has them finds them there next time as any other tree,
    // and the laptop goes on writing them meanwhile.
    let mut again = BTreeMap::new();
    if !made.is_empty() {
        let _turn = laptop::take_turn(true)?;
        let mut record = takeover::load()?;
        for (&tree, now) in &made {
            let was = record.trees.get(tree).is_some_and(|taken| !taken.made);
            let taken = taken_now(repo, now, !was);
            since.push(since_of(&copy, tree, &taken)?);
            record.trees.insert(tree.to_owned(), taken);
            again.insert(tree.to_owned(), was);
        }
        laptop::write_json(&takeover::path()?, &record)?;
    }

    let sending: Vec<String> = outcomes
        .iter()
        .filter(|(_, outcome)| matches!(outcome.fate, Fate::Send { .. }))
        .map(|(tree, _)| tree.clone())
        .collect();
    if sending.is_empty() && moves.is_empty() {
        return Ok(outcomes);
    }
    let sent = send(
        link,
        repo,
        &copy,
        &sending,
        &again,
        &mut outcomes,
        &compared.trees,
        &since,
        trees,
        &moves,
        &compared.branches,
    );
    if let Err(err) = sent {
        let why = format!("did not land on the server: {err:#}");
        for tree in &sending {
            if let Some(outcome) = outcomes.get_mut(tree) {
                outcome.fate = Fate::Failed(why.clone());
            }
        }
        return Ok(outcomes);
    }
    // Checked as the server has them now, so a tree counts as landed only
    // when it stands there as it does here.
    let check: Vec<Since> = since
        .into_iter()
        .filter(|since| sending.contains(&since.tree))
        .collect();
    let ack = ask(
        link,
        Request::MirrorCompare {
            repo: repo.to_owned(),
            branches: Vec::new(),
            trees: check,
            made: Vec::new(),
        },
    );
    let stood = ack.and_then(|ack| {
        ack.handback
            .and_then(|handback| handback.compared)
            .context("the server did not say how it stands")
    });
    for tree in &sending {
        let Some(outcome) = outcomes.get_mut(tree) else {
            continue;
        };
        let Fate::Send { now, .. } = &outcome.fate else {
            continue;
        };
        let there = match &stood {
            Ok(compared) => compared.trees.iter().find(|stood| stood.tree == *tree),
            Err(_) => None,
        };
        outcome.fate = match there {
            Some(there) if Now::there(there) == **now => Fate::Back(now.clone()),
            Some(there) => Fate::Failed(format!(
                "did not land on the server as sent: {}",
                differences(there, &Now::there(there), now).join(", ")
            )),
            None => Fate::Failed(match &stood {
                Err(err) => format!("could not check it landed: {err:#}"),
                Ok(_) => "the server did not say how it stands".into(),
            }),
        };
    }
    Ok(outcomes)
}

/// What becomes of the tree at `tree`, `now` here, `stood` on the server,
/// given how it stood at the takeover; adds the move of its branch to
/// `moves` when its version here wins over one the server moved too.
fn decide(
    tree: &str,
    now: &Now,
    stood: &Stood,
    taken: &Taken,
    keep: Option<Keep>,
    tips: &BTreeMap<&str, &Tip>,
    moves: &mut BTreeMap<String, Move>,
) -> Result<Outcome> {
    if let Some(why) = &stood.missing {
        return Ok(Outcome::left(why.clone()));
    }
    if !stood.busy.is_empty() {
        let processes: Vec<String> = stood
            .busy
            .iter()
            .map(|process| format!("{} ({})", process.pid, process.command))
            .collect();
        return Ok(Outcome::left(format!(
            "a process on the server is working in it: {}; stop it and run tether handback again",
            processes.join(", ")
        )));
    }
    let then = Now::then(taken);
    let there = Now::there(stood);
    if there == *now || *now == then {
        return Ok(Outcome {
            fate: Fate::Back(Box::new(now.clone())),
            saved: Vec::new(),
            remove: Vec::new(),
        });
    }
    let server_changed = there != then;
    match keep {
        _ if !server_changed => {}
        None => {
            return Ok(Outcome::left(format!(
                "changed on the server too since the takeover: {}; pass --keep laptop or --keep server to say which version wins",
                differences(stood, &there, &then).join(", ")
            )));
        }
        Some(Keep::Server) => return keep_server(tree, now, &then),
        Some(Keep::Laptop) => {}
    }
    // A branch made here has no tip on the server, and its move makes it.
    if let Some(branch) = &now.branch
        && let Some(tip) = tips.get(format!("refs/heads/{branch}").as_str())
    {
        let name = format!("refs/heads/{branch}");
        let moved_here = moves.contains_key(&name);
        if tip.oid != now.head && !moved_here {
            // Moved on the server too: only the tree's own commits there,
            // which its saved state keeps, may go.
            if server_changed && stood.head == tip.oid && stood.branch.as_ref() == Some(branch) {
                moves.insert(
                    name.clone(),
                    Move {
                        name,
                        from: tip.oid.clone(),
                        to: now.head.clone(),
                    },
                );
            } else {
                return Ok(Outcome::left(format!(
                    "{branch} moved on the server too since the takeover, which handback does not merge"
                )));
            }
        }
        if moves.contains_key(&format!("refs/heads/{branch}"))
            && let Some(path) = tip.checked_out.iter().find(|path| *path != tree)
        {
            return Ok(Outcome::left(format!(
                "{branch} moved on this laptop and is checked out at {path} on the server too"
            )));
        }
    }
    Ok(Outcome {
        fate: Fate::Send {
            now: Box::new(now.clone()),
            save: server_changed,
        },
        saved: Vec::new(),
        remove: Vec::new(),
    })
}

/// Why the tree at `tree`, made here and standing as `now`, cannot be made
/// on the server, given the server's branches, `tips`, and the `moves`
/// that go with it; `None` when it can.
fn settle(
    tree: &str,
    now: &Now,
    tips: &BTreeMap<&str, &Tip>,
    moves: &BTreeMap<String, Move>,
) -> Option<String> {
    let branch = now.branch.as_ref()?;
    let name = format!("refs/heads/{branch}");
    // A branch made here is made on the server by its move.
    let tip = tips.get(name.as_str())?;
    let at = moves
        .get(&name)
        .map_or(tip.oid.as_str(), |moved| moved.to.as_str());
    if at != now.head {
        return Some(format!(
            "made on this laptop on {branch}, which moved on the server too since the takeover, which handback does not merge"
        ));
    }
    tip.checked_out
        .iter()
        .find(|path| *path != tree)
        .map(|path| {
            format!("made on this laptop on {branch}, which is checked out at {path} on the server")
        })
}

/// How the tree at `tree` stood when `taken` recorded it, as the server is
/// told it.
fn since_of(copy: &Path, tree: &str, taken: &Taken) -> Result<Since> {
    Ok(Since {
        tree: tree.to_owned(),
        head: taken.baseline.head.clone(),
        branch: taken.baseline.branch.clone(),
        files: taken.baseline.tree.clone(),
        outside: outside(copy, &taken.baseline.head, &taken.baseline.tree)
            .context("could not read how it stood at the takeover")?,
        folders: holdings(&Now::then(taken).folders),
        since: taken
            .last_contact
            .unwrap_or(taken.at)
            .min(taken.at)
            .saturating_sub(SLACK),
    })
}

/// A record of a tree of `repo` taken over now, as it stands, `now`;
/// `made` when this laptop made it.
fn taken_now(repo: &str, now: &Now, made: bool) -> Taken {
    Taken {
        repo: repo.to_owned(),
        at: state::now(),
        last_contact: state::last_contact(),
        behind: false,
        baseline: Baseline {
            head: now.head.clone(),
            branch: now.branch.clone(),
            tree: now.files.clone(),
            folders: holdings(&now.folders)
                .into_iter()
                .map(|holding| Folder {
                    folder: holding.folder,
                    files: holding
                        .files
                        .into_iter()
                        .map(|kept| takeover::File {
                            path: kept.path,
                            len: kept.len,
                            hash: crate::protocol::hex(&kept.hash),
                        })
                        .collect(),
                })
                .collect(),
        },
        made,
    }
}

/// What differs in the tree `stood`, standing as `there` on the server,
/// from `then`: its branch, HEAD, each file the server names, and each
/// file in its folders.
fn differences(stood: &Stood, there: &Now, then: &Now) -> Vec<String> {
    let short = |oid: &str| oid[..oid.len().min(10)].to_owned();
    let on = |branch: &Option<String>| match branch {
        Some(branch) => format!("on {branch}"),
        None => "detached".to_owned(),
    };
    let mut what = Vec::new();
    if there.branch != then.branch {
        what.push(format!(
            "{} rather than {}",
            on(&there.branch),
            on(&then.branch)
        ));
    }
    if there.head != then.head {
        what.push(format!(
            "HEAD at {} rather than {}",
            short(&there.head),
            short(&then.head)
        ));
    }
    let mut files: Vec<String> = Vec::new();
    if there.files != then.files {
        if stood.changed.is_empty() {
            files.push("its files".into());
        } else {
            files.extend(stood.changed.iter().cloned());
        }
    }
    let paths: BTreeSet<&(String, String)> =
        there.folders.keys().chain(then.folders.keys()).collect();
    for key in paths {
        if there.folders.get(key) != then.folders.get(key) {
            files.push(Path::new(&key.0).join(&key.1).display().to_string());
        }
    }
    if files.len() > NAMED {
        let more = files.len() - NAMED;
        files.truncate(NAMED);
        files.push(format!("and {more} more"));
    }
    what.extend(files);
    what
}

/// Saves this laptop's version of the tree at `tree`, which the server's
/// wins over: its working files as a commit under `refs/tether/kept/`,
/// and each file in its folders changed since `then` copied aside, to be
/// removed once the tree is the server's again, so the server's goes in
/// whole rather than added to it.
fn keep_server(tree: &str, now: &Now, then: &Now) -> Result<Outcome> {
    let at = state::now();
    let name = super::save_state(Path::new(tree), "this laptop", at)?;
    let mut saved = vec![format!(
        "this laptop's version is kept as {name} in its repository; see it with git -C {tree} show {name}"
    )];
    let remove: Vec<(String, String)> = now
        .folders
        .iter()
        .filter(|(key, held)| then.folders.get(*key) != Some(*held))
        .map(|(key, _)| key.clone())
        .collect();
    let changed: Vec<(PathBuf, String)> = remove
        .iter()
        .map(|(folder, path)| (PathBuf::from(folder), path.clone()))
        .collect();
    if let Some(dir) = super::aside(&changed, &name)? {
        saved.push(format!(
            "this laptop's transcripts and run files that changed were copied to {}",
            dir.display()
        ));
    }
    let mut back = now.clone();
    for key in &remove {
        back.folders.remove(key);
    }
    Ok(Outcome {
        fate: Fate::Back(Box::new(back)),
        saved,
        remove,
    })
}

/// Sends the server the commits it lacks for `moves` and the trees in
/// `sending`, and their files and folders, which it holds until the last
/// request, which writes them all in; `since` is how each stood at the
/// takeover. Those of them in `made` were made here, and are made on the
/// server, each `true` there when the server had it and removed it since.
#[allow(clippy::too_many_arguments)]
fn send(
    link: &Link,
    repo: &str,
    copy: &Path,
    sending: &[String],
    made: &BTreeMap<String, bool>,
    outcomes: &mut BTreeMap<String, Outcome>,
    stood: &[Stood],
    since: &[Since],
    trees: &[(&str, &Taken)],
    moves: &BTreeMap<String, Move>,
    tips: &[Tip],
) -> Result<()> {
    let mut returning = Vec::new();
    let mut making = Vec::new();
    let mut wanted: Vec<String> = moves.values().map(|moved| moved.to.clone()).collect();
    for tree in sending {
        if made.contains_key(tree)
            && let Some(Fate::Send { now, .. }) = outcomes.get(tree).map(|outcome| &outcome.fate)
        {
            wanted.push(now.head.clone());
            making.push(Made {
                tree: tree.clone(),
                head: now.head.clone(),
                branch: now.branch.clone(),
            });
            continue;
        }
        let (Some(Fate::Send { now, save }), Some(stood), Some(since), Some((_, taken))) = (
            outcomes.get(tree).map(|outcome| &outcome.fate),
            stood.iter().find(|stood| stood.tree == *tree),
            since.iter().find(|since| since.tree == *tree),
            trees.iter().find(|(path, _)| path == tree),
        ) else {
            continue;
        };
        let then = Now::then(taken);
        wanted.push(now.head.clone());
        returning.push(Returning {
            tree: tree.clone(),
            head: now.head.clone(),
            branch: now.branch.clone(),
            save: *save,
            aside: if *save {
                Now::there(stood)
                    .folders
                    .iter()
                    .filter(|(key, held)| then.folders.get(*key) != Some(*held))
                    .map(|((folder, path), _)| {
                        Path::new(folder).join(path).to_string_lossy().into_owned()
                    })
                    .collect()
            } else {
                Vec::new()
            },
            since: since.clone(),
            seen: stood.clone(),
        });
    }
    let mut haves: Vec<String> = tips.iter().map(|tip| tip.oid.clone()).collect();
    haves.extend(trees.iter().map(|(_, taken)| taken.baseline.head.clone()));
    let haves = super::present(copy, &haves)?;
    let bundle = bundle(link, repo, copy, &wanted, &haves)?;
    for tree in sending {
        if made.contains_key(tree)
            && let Some(Fate::Send { now, .. }) = outcomes.get(tree).map(|outcome| &outcome.fate)
        {
            // Made on the server from its HEAD, so each file that differs
            // from HEAD crosses, and each in its folders whole.
            let paths = diff(copy, &now.head, &now.files)?;
            send_files(link, repo, tree, copy, &now.files, &paths)?;
            let none = Now {
                folders: Files::new(),
                ..(**now).clone()
            };
            send_folders(link, repo, tree, now, &none)?;
            continue;
        }
        let (Some(Fate::Send { now, save }), Some(stood), Some((_, taken))) = (
            outcomes.get(tree).map(|outcome| &outcome.fate),
            stood.iter().find(|stood| stood.tree == *tree),
            trees.iter().find(|(path, _)| path == tree),
        ) else {
            continue;
        };
        let then = Now::then(taken);
        // Each file changed here since the takeover, and when the server's
        // changes lose, each it changed too.
        let mut paths = diff(copy, &then.files, &now.files)?;
        if *save {
            paths.extend(stood.changed.iter().cloned());
        }
        send_files(link, repo, tree, copy, &now.files, &paths)?;
        send_folders(link, repo, tree, now, &Now::there(stood))?;
    }
    let ack = ask(
        link,
        Request::MirrorReturn {
            repo: repo.to_owned(),
            bundle,
            moves: moves.values().cloned().collect(),
            trees: returning,
            made: making,
        },
    )?;
    for handed in ack
        .handback
        .map(|handback| handback.handed)
        .unwrap_or_default()
    {
        if let Some(outcome) = outcomes.get_mut(&handed.tree) {
            outcome.saved.extend(handed.saved);
        }
    }
    for (tree, &again) in made {
        if let Some(outcome) = outcomes.get_mut(tree) {
            outcome.saved.push(format!(
                "{} as a plain git worktree, which treehouse has not provisioned: its ignored files, such as .env and dependencies, are not there",
                if again {
                    "the server no longer had it, so it was made there again"
                } else {
                    "made on the server"
                }
            ));
        }
    }
    Ok(())
}

/// Bundles the commits among `wanted` that `haves` leave out, and spools
/// the bundle on the server in pieces; returns its length, 0 when there
/// was nothing to send.
fn bundle(
    link: &Link,
    repo: &str,
    copy: &Path,
    wanted: &[String],
    haves: &[String],
) -> Result<u64> {
    if wanted.is_empty() {
        return Ok(0);
    }
    let excluded: Vec<String> = haves.iter().map(|oid| format!("^{oid}")).collect();
    let count = run(git_in(copy)
        .args(["rev-list", "--count"])
        .args(wanted)
        .args(&excluded))?;
    if count.trim() == "0" {
        return Ok(0);
    }
    // A bundle names refs, so each commit wanted gets one of its own for
    // as long as the bundle is made.
    let refs: Vec<String> = (0..wanted.len())
        .map(|n| format!("refs/tether/handback/{n}"))
        .collect();
    let set: String = refs
        .iter()
        .zip(wanted)
        .map(|(name, oid)| format!("update {name} {oid}\n"))
        .collect();
    run_with(git_in(copy).args(["update-ref", "--stdin"]), set.as_bytes())?;
    let file = laptop::data_dir()?.join(format!("handback-{}.bundle", std::process::id()));
    let made = run(git_in(copy)
        .args(["bundle", "create", "--quiet"])
        .arg(&file)
        .args(&refs)
        .args(&excluded));
    let unset: String = refs.iter().map(|name| format!("delete {name}\n")).collect();
    let _ = run_with(
        git_in(copy).args(["update-ref", "--stdin"]),
        unset.as_bytes(),
    );
    made?;
    let sent = (|| -> Result<u64> {
        let mut bundle = fs::File::open(&file)?;
        let mut offset = 0;
        loop {
            let mut data = Vec::new();
            (&mut bundle).take(PIECE).read_to_end(&mut data)?;
            if data.is_empty() {
                return Ok(offset);
            }
            let len = data.len() as u64;
            ask(
                link,
                Request::MirrorPiece {
                    repo: repo.to_owned(),
                    offset,
                    data: Blob(data),
                },
            )?;
            offset += len;
        }
    })();
    let _ = fs::remove_file(&file);
    sent
}

/// Each file of the git tree `files` whose blob is not the one HEAD, the
/// commit `head`, has, in the copy at `copy`.
fn outside(copy: &Path, head: &str, files: &str) -> Result<Vec<Entry>> {
    let out = raw_diff(copy, head, files)?;
    Ok(out
        .into_iter()
        .map(|(mode, oid, path)| Entry { path, mode, oid })
        .collect())
}

/// The paths whose blobs differ between the git trees `from` and `to`.
fn diff(copy: &Path, from: &str, to: &str) -> Result<BTreeSet<String>> {
    Ok(raw_diff(copy, from, to)?
        .into_iter()
        .map(|(_, _, path)| path)
        .collect())
}

/// Each file that differs from `from` in `to`, as `git diff-tree` writes
/// it raw: its mode and blob in `to`, `None` when `to` has none, and its
/// path.
fn raw_diff(copy: &Path, from: &str, to: &str) -> Result<Vec<(u32, Option<String>, String)>> {
    let mut cmd = git_in(copy);
    cmd.args(["diff-tree", "-r", "-z", "--no-renames", from, to]);
    let out = cmd.output().context("could not run git")?;
    super::check(&cmd, &out)?;
    let mut fields = out.stdout.split(|&b| b == 0);
    let mut entries = Vec::new();
    while let Some(head) = fields.next() {
        let Some(path) = fields.next() else {
            break;
        };
        // `:<mode> <mode> <blob> <blob> <status>`; a name the link cannot
        // carry is left behind.
        let head = String::from_utf8_lossy(head);
        let parts: Vec<&str> = head.trim_start_matches(':').split(' ').collect();
        let (Some(mode), Some(oid), Some(status), Ok(path)) = (
            parts.get(1),
            parts.get(3),
            parts.get(4),
            std::str::from_utf8(path),
        ) else {
            continue;
        };
        let mode = u32::from_str_radix(mode, 8).unwrap_or(0);
        let oid = (!status.starts_with('D')).then(|| (*oid).to_owned());
        entries.push((mode, oid, path.to_owned()));
    }
    Ok(entries)
}

/// Sends `paths` of the tree at `tree` as the git tree `files` has them,
/// whole, or removed where it has none, in batches.
fn send_files(
    link: &Link,
    repo: &str,
    tree: &str,
    copy: &Path,
    files: &str,
    paths: &BTreeSet<String>,
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let entries = listing(copy, files)?;
    let mut changes = Vec::new();
    for path in paths {
        let change = match entries.get(path) {
            None => Change::Removed { path: path.clone() },
            // A submodule's commit, which is not this tree's to send.
            Some((0o160000, _)) => continue,
            Some((0o120000, oid)) => Change::Link {
                path: path.clone(),
                target: String::from_utf8(blob(copy, oid)?)
                    .with_context(|| format!("{path} links to a path that is not UTF-8"))?,
            },
            Some((mode, oid)) => {
                let bytes = blob(copy, oid)?;
                let Some((data, _)) = super::pack(bytes.as_slice())? else {
                    bail!("{path} is over 32 MiB compressed, which the mirror does not carry");
                };
                Change::File {
                    path: path.clone(),
                    data: Blob(data),
                    exec: mode & 0o100 != 0,
                }
            }
        };
        changes.push(change);
    }
    in_batches(changes, |changes| {
        ask(
            link,
            Request::MirrorFiles {
                repo: repo.to_owned(),
                tree: tree.to_owned(),
                changes,
            },
        )
        .map(|_| ())
    })
}

/// Each file of the git tree `files` in the copy at `copy`, by its path,
/// with its mode and blob.
fn listing(copy: &Path, files: &str) -> Result<BTreeMap<String, (u32, String)>> {
    let mut cmd = git_in(copy);
    cmd.args(["ls-tree", "-r", "-z", files]);
    let out = cmd.output().context("could not run git")?;
    super::check(&cmd, &out)?;
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter_map(|line| {
            // `<mode> <type> <blob>\t<path>`
            let line = std::str::from_utf8(line).ok()?;
            let (head, path) = line.split_once('\t')?;
            let mut parts = head.split(' ');
            let mode = u32::from_str_radix(parts.next()?, 8).ok()?;
            let oid = parts.nth(1)?.to_owned();
            Some((path.to_owned(), (mode, oid)))
        })
        .collect())
}

/// The bytes of the blob `oid` in the copy at `copy`.
fn blob(copy: &Path, oid: &str) -> Result<Vec<u8>> {
    let mut cmd = git_in(copy);
    cmd.args(["cat-file", "blob", oid]).stdout(Stdio::piped());
    let out = cmd.output().context("could not run git")?;
    super::check(&cmd, &out)?;
    Ok(out.stdout)
}

/// Sends each file in the tree's folders that differs from the server's,
/// `there`: one that only grows from the server's length when the server's
/// is its start, any other whole, and one the server has that is not here
/// removed.
fn send_folders(link: &Link, repo: &str, tree: &str, now: &Now, there: &Now) -> Result<()> {
    let mut by_folder: BTreeMap<&str, Vec<Change>> = BTreeMap::new();
    let keys: BTreeSet<&(String, String)> =
        now.folders.keys().chain(there.folders.keys()).collect();
    for key in keys {
        let (folder, path) = key;
        let (here, theirs) = (now.folders.get(key), there.folders.get(key));
        if here == theirs {
            continue;
        }
        let changes = by_folder.entry(folder.as_str()).or_default();
        let Some(&(len, _)) = here else {
            changes.push(Change::Removed { path: path.clone() });
            continue;
        };
        let rel = Path::new(path);
        let root = Path::new(folder);
        if super::through_link(root, rel) {
            bail!("{path} in {folder} is reached through a link");
        }
        let full = root.join(rel);
        // From the server's length when its file is the start of this one.
        let from = match theirs {
            Some(&(their_len, hash))
                if super::grows(path)
                    && their_len <= len
                    && super::hash_of(&full, their_len)? == Some(hash) =>
            {
                Some(their_len)
            }
            _ => None,
        };
        let mut file = fs::File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&full)
            .with_context(|| format!("could not read {}", full.display()))?;
        if !super::grows(path) {
            let Some((data, _)) = super::pack((&mut file).take(len))? else {
                bail!("{path} is over 32 MiB compressed, which the mirror does not carry");
            };
            changes.push(Change::File {
                path: path.clone(),
                data: Blob(data),
                exec: false,
            });
            continue;
        }
        // A growing file goes in pieces, the first in place of the
        // server's when its start is not the server's.
        let mut at = from.unwrap_or(0);
        let mut whole = from.is_none();
        file.seek(SeekFrom::Start(at))?;
        while at < len || whole {
            let mut bytes = Vec::new();
            (&mut file)
                .take((len - at).min(CHUNK))
                .read_to_end(&mut bytes)?;
            let Some((data, _)) = super::pack(bytes.as_slice())? else {
                bail!("a piece of {path} passed the cap on a compressed file");
            };
            changes.push(if whole {
                Change::File {
                    path: path.clone(),
                    data: Blob(data),
                    exec: false,
                }
            } else {
                Change::Append {
                    path: path.clone(),
                    offset: at,
                    data: Blob(data),
                }
            });
            whole = false;
            if bytes.is_empty() {
                break;
            }
            at += bytes.len() as u64;
        }
    }
    for (folder, changes) in by_folder {
        in_batches(changes, |changes| {
            let ack = ask(
                link,
                Request::MirrorFolder {
                    repo: repo.to_owned(),
                    tree: tree.to_owned(),
                    folder: folder.to_owned(),
                    changes,
                },
            )?;
            if let Some(length) = ack.lengths.first() {
                bail!(
                    "the server's {} is {} bytes long, not as it said",
                    length.path,
                    length.len
                );
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Sends `changes` through `send` in batches of at most [`BATCH`]
/// compressed bytes, in order, a larger change alone.
fn in_batches(changes: Vec<Change>, mut send: impl FnMut(Vec<Change>) -> Result<()>) -> Result<()> {
    let mut batch = Vec::new();
    let mut size = 0;
    for change in changes {
        let len = match &change {
            Change::File { path, data, .. } | Change::Append { path, data, .. } => {
                path.len() + data.0.len()
            }
            Change::Link { path, target } => path.len() + target.len(),
            Change::Removed { path } => path.len(),
        };
        if size + len > BATCH && !batch.is_empty() {
            send(std::mem::take(&mut batch))?;
            size = 0;
        }
        size += len;
        batch.push(change);
    }
    if !batch.is_empty() {
        send(batch)?;
    }
    Ok(())
}

/// Files by folder and path as the link carries them.
fn holdings(files: &Files) -> Vec<Holding> {
    let mut held: Vec<Holding> = Vec::new();
    for ((folder, path), &(len, hash)) in files {
        let kept = Kept {
            path: path.clone(),
            len,
            hash,
        };
        match held.last_mut() {
            Some(last) if last.folder == *folder => last.files.push(kept),
            _ => held.push(Holding {
                folder: folder.clone(),
                files: vec![kept],
            }),
        }
    }
    held
}
