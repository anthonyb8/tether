//! The server's side of the mirror, inside the hub: which laptops have it
//! on, what each holds of each repository, and sending each what it lacks.
//!
//! A repository goes to a laptop whole each time it changes: its branches,
//! remotes and trees, with a bundle of the commits the laptop lacks, named
//! by the tips the laptop holds. Each laptop has at most one of each
//! repository's updates in flight, so they apply in order there, and a
//! change made while one crosses goes in the next.
//!
//! A tree's saved files go to each laptop that has its copy of the tree in
//! place, in batches, with at most one of each tree's in flight, so a burst
//! of saves made while one crosses goes in the next.
//!
//! So do a tree's folders outside it, each on its own: a laptop's first
//! copy of one carries what was written in it in the last week, and each
//! change after that what it touched, a growing file from the length the
//! laptop's copy has.
//!
//! Before any of a tree's files, and again whenever they may have gone
//! unseen, the laptop's copy of the tree catches up: the laptop lists what
//! it holds outside HEAD and in the tree's folders, and only what differs
//! from the server's goes, by the same batches as a save.
//!
//! A laptop that took a tree over says so as it joins, and is sent nothing
//! of that tree or its repository from then: no update, file, folder,
//! catch-up or removal.
//!
//! When it hands trees back, it sends the hub its commits, files and
//! folders by the same requests, which the hub writes into its trees
//! ([`super::landing`]) without watching them meanwhile, so what it writes
//! is not sent back as a save. Once the laptop says it no longer writes
//! them, each laptop's copy of each catches up, and the mirror carries on.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Once, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};

use super::files::{self, Loaded, Watcher};
use super::folders::{self, Found};
use super::{BATCH, PIECE, git_in, landing, run};
use crate::bench::Charge;
use crate::config;
use crate::hub::answer;
use crate::link::{Failed, Link};
use crate::protocol::{
    Ack, Blob, Change, Compared, Handback, Handed, Hash, Have, Held, Holding, Kept, Kind, Length,
    Place, Repo, Request, TreeState, TreeStatus, Writing,
};

/// A file larger than this is read once the files before it are sent, as
/// reading and compressing it takes a while.
const LARGE: u64 = 1024 * 1024;
/// How many of a laptop's large mirror messages, batches of files or of a
/// folder's changes and pieces of a bundle, are on their way to it at
/// once, across every tree and repository. The link queues what it is
/// given without limit, so this is what keeps a first copy of many trees
/// to a few tens of MiB in the hub's memory rather than GiB.
const IN_FLIGHT: usize = 2;
/// How long a laptop that joins waits for the hub's first look at the
/// roots before it is told which of its copies the server no longer has.
const WALK: Duration = Duration::from_secs(60);

/// A repository on the server as last read.
#[derive(Debug, PartialEq, Eq)]
pub struct Source {
    pub repo: Repo,
    /// Its git directory.
    pub dir: PathBuf,
    /// The refs a bundle of it names: each branch, each tracking ref that
    /// crosses, and the HEAD of each detached tree, as `worktrees/<id>/HEAD`, since a bundle names only
    /// refs.
    pub refs: Vec<String>,
}

impl Source {
    /// Whether it has a tree at `tree` under the roots.
    pub(super) fn has_tree(&self, tree: &str) -> bool {
        self.repo.trees.iter().any(|t| t.path == tree)
    }

    /// Every commit the laptop must have.
    fn tips(&self) -> Vec<String> {
        let mut tips: Vec<String> = self
            .repo
            .branches
            .iter()
            .map(|branch| branch.oid.clone())
            .chain(self.repo.trees.iter().map(|tree| tree.oid.clone()))
            .chain(self.repo.tracking.iter().map(|tracked| tracked.oid.clone()))
            .collect();
        tips.sort();
        tips.dedup();
        tips
    }
}

pub struct Server {
    /// The server's home, which a laptop's must match.
    home: String,
    pub roots: Vec<PathBuf>,
    /// The folder `tether bench` saves its probe in, mirrored as a root is.
    probe: Option<PathBuf>,
    /// Every repository with a tree under the roots, as last read, by its
    /// source.
    repos: Mutex<BTreeMap<String, Arc<Source>>>,
    peers: Mutex<Vec<Arc<Peer>>>,
    /// Started when the first laptop with the mirror on joins.
    watching: Once,
    /// The trees' files, watched from then.
    files: OnceLock<Arc<Watcher>>,
    /// Each tree's folders outside it, as templates `super::folder` fills
    /// in.
    templates: Vec<String>,
    /// Those folders, watched from then.
    folders: OnceLock<Arc<folders::Watcher>>,
    /// Signalled with each batch of files a laptop takes, for a probe.
    taken: (Mutex<()>, Condvar),
    /// What the first look at the roots found, once it is done.
    walked: (Mutex<Option<Walk>>, Condvar),
}

/// A connected laptop the hub asked about the mirror.
struct Peer {
    name: String,
    link: Arc<Link>,
    /// Why nothing is sent to it, `None` while the mirror is on.
    off: Option<String>,
    /// The trees it took over as the server was down, which it writes now,
    /// so nothing of them or their repositories is sent to it; said as it
    /// joins, and again when it takes trees over while joined.
    writing: Mutex<Vec<Writing>>,
    /// The trees of those it is handing back now, whose changes the hub
    /// does not watch for while it writes them, so what it writes is not
    /// sent back as a save.
    applying: Mutex<BTreeSet<String>>,
    repos: Mutex<HashMap<String, Sync>>,
    /// Each tree's files, by its path.
    files: Mutex<HashMap<String, Files>>,
    /// Each tree's folders outside it, by their paths.
    folders: Mutex<HashMap<String, Folder>>,
    /// Its large messages on their way now.
    slots: Slots,
}

impl Peer {
    /// Whether it took over a tree of the repository at `repo`, whose
    /// branches it moves now.
    fn writes_repo(&self, repo: &str) -> bool {
        let writing = self.writing.lock().unwrap();
        writing.iter().any(|writing| writing.repo == repo)
    }

    fn writes_tree(&self, tree: &str) -> bool {
        let writing = self.writing.lock().unwrap();
        writing.iter().any(|writing| writing.tree == tree)
    }
}

/// A count of messages on their way to one laptop, held to [`IN_FLIGHT`].
#[derive(Default)]
struct Slots {
    taken: Mutex<usize>,
    freed: Condvar,
}

impl Slots {
    /// Waits for a slot, held until the slot is dropped.
    fn take(&self) -> Slot<'_> {
        let mut taken = self.taken.lock().unwrap();
        while *taken >= IN_FLIGHT {
            taken = self.freed.wait(taken).unwrap();
        }
        *taken += 1;
        Slot(self)
    }
}

struct Slot<'a>(&'a Slots);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        *self.0.taken.lock().unwrap() -= 1;
        self.0.freed.notify_one();
    }
}

/// Where one tree's folder outside it stands with one laptop.
struct Folder {
    /// The tree it is the folder of.
    tree: String,
    /// Paths in it written, removed or renamed since the last batch was
    /// read; the tree's catch-up adds the folder itself, for the laptop's
    /// first copy.
    pending: BTreeSet<PathBuf>,
    /// Those of them made or renamed in.
    fresh: BTreeSet<PathBuf>,
    /// Whether the next batch is a first copy, which leaves out files
    /// older than [`folders::FIRST`].
    first: bool,
    /// What the laptop holds of each file, by its path in the folder.
    sent: BTreeMap<String, Holds>,
    /// Files left behind as too large.
    skipped: BTreeSet<String>,
    /// Whether files may be missing there, as after a batch failed, until
    /// a first copy is made again.
    stale: bool,
    busy: bool,
}

impl Folder {
    /// A folder whose first copy waits for its tree's catch-up, which says
    /// what the laptop holds of it.
    fn new(tree: &str) -> Folder {
        Folder {
            tree: tree.to_owned(),
            pending: BTreeSet::new(),
            fresh: BTreeSet::new(),
            first: false,
            sent: BTreeMap::new(),
            skipped: BTreeSet::new(),
            stale: false,
            busy: false,
        }
    }
}

/// What a laptop holds of a file in a folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// A growing file, this long.
    Len(u64),
    Whole(Held),
}

/// Where one tree's files stand with one laptop.
#[derive(Default)]
struct Files {
    /// Paths saved, removed or renamed since the last batch was read.
    pending: BTreeSet<PathBuf>,
    /// Each file the laptop took since the hub started, by its path in the
    /// tree, so one saved again unchanged is not sent again.
    sent: BTreeMap<String, Held>,
    /// Files left behind as too large.
    skipped: BTreeSet<String>,
    /// Whether files may be missing there, as after a batch failed.
    stale: bool,
    /// Whether a batch is being read or is crossing now.
    busy: bool,
    /// Whether the laptop's copy caught up since it joined, or since the
    /// tree went stale; until then its next round is a catch-up.
    caught_up: bool,
}

/// Where one repository stands with one laptop.
#[derive(Default)]
struct Sync {
    /// The commits the laptop's copy has, by their tips.
    haves: Vec<String>,
    /// What it was last sent, once it applied.
    sent: Option<Arc<Source>>,
    /// Its trees as the laptop last said.
    trees: Vec<TreeStatus>,
    /// Whether an update is crossing now.
    busy: bool,
    /// Whether the repository changed since the update crossing now was read.
    dirty: bool,
}

impl Server {
    pub fn new(roots: Vec<PathBuf>, templates: Vec<String>) -> Result<Server> {
        let home = std::env::var("HOME").context("HOME is not set")?;
        Ok(Server {
            home,
            roots,
            probe: super::probe_root().ok(),
            repos: Mutex::default(),
            peers: Mutex::default(),
            watching: Once::new(),
            files: OnceLock::new(),
            templates,
            folders: OnceLock::new(),
            taken: Default::default(),
            walked: Default::default(),
        })
    }

    /// The roots, and the probe's folder, which the mirror makes once
    /// there is a root to mirror, so a probe tree made in it is seen.
    pub fn watched(&self) -> Vec<PathBuf> {
        if let Some(probe) = &self.probe {
            let _ = fs::create_dir_all(probe);
        }
        self.roots.iter().chain(&self.probe).cloned().collect()
    }

    /// Asks a laptop that joined whether it has the mirror on, and what its
    /// copies hold, then sends it every repository. A server with none of
    /// its roots asks nothing.
    pub fn joined(self: &Arc<Self>, name: String, link: Arc<Link>) {
        if !self.roots.iter().any(|root| root.is_dir()) {
            return;
        }
        let ack = answer(
            link.request(Request::MirrorHello {
                home: self.home.clone(),
            }),
            "the laptop",
        );
        let writing = ack.writing;
        let (off, haves) = match (ack.error, ack.holding) {
            (Some(reason), _) => (Some(reason), Vec::new()),
            (None, None) => (
                Some(
                    "the mirror is off there; set enabled = true in ~/.config/tether/mirror.toml on it"
                        .into(),
                ),
                Vec::new(),
            ),
            (None, Some(haves)) => (None, haves),
        };
        let on = off.is_none();
        let held: Vec<String> = haves.iter().map(|have| have.source.clone()).collect();
        let peer = Arc::new(Peer {
            name,
            link,
            off,
            writing: Mutex::new(writing),
            applying: Mutex::default(),
            repos: Mutex::new(
                haves
                    .into_iter()
                    .map(|Have { source, oids }| {
                        (
                            source,
                            Sync {
                                haves: oids,
                                ..Sync::default()
                            },
                        )
                    })
                    .collect(),
            ),
            files: Mutex::default(),
            folders: Mutex::default(),
            slots: Slots::default(),
        });
        self.peers.lock().unwrap().push(Arc::clone(&peer));
        if !on {
            return;
        }
        self.watching.call_once(|| {
            match Watcher::start(Arc::clone(self)) {
                Ok(watcher) => drop(self.files.set(watcher)),
                Err(err) => {
                    eprintln!("tether hub: the mirror will not send saved files: {err:#}")
                }
            }
            match folders::Watcher::start(Arc::clone(self)) {
                Ok(watcher) => drop(self.folders.set(watcher)),
                Err(err) => {
                    eprintln!("tether hub: the mirror will not send trees' folders: {err:#}")
                }
            }
            let server = Arc::clone(self);
            thread::spawn(move || super::watch::run(&server));
        });
        let sources: Vec<String> = self.repos.lock().unwrap().keys().cloned().collect();
        for source in sources {
            self.kick(&peer, &source);
        }
        self.drop_gone(&peer, held);
    }

    /// Tells `peer` of each repository among `held`, those it holds a copy
    /// of, that the server no longer has a tree of under its roots, once
    /// the roots have been read, so it removes the copy and its trees.
    fn drop_gone(&self, peer: &Peer, held: Vec<String>) {
        let walked = self.walked.0.lock().unwrap();
        let (walked, _) = self
            .walked
            .1
            .wait_timeout_while(walked, WALK, |walked| walked.is_none())
            .unwrap();
        let Some(walk) = walked.clone() else {
            return;
        };
        drop(walked);
        // A repository not found may be one under a root that was not
        // there, or behind a tree that could not be followed to it.
        if !walk.whole {
            eprintln!(
                "tether hub: not every mirror root could be read whole, so {} keeps every copy it holds",
                peer.name
            );
            return;
        }
        for source in held {
            if self.source(&source).is_some() || peer.writes_repo(&source) {
                continue;
            }
            // Its tree is still under the roots, which says it is not gone,
            // though it could not be read.
            if walk.found.contains(&source) {
                let why = if walk.unread.contains(&source) {
                    "could not be read here"
                } else {
                    "still has a tree under the roots"
                };
                eprintln!(
                    "tether hub: {} keeps its copy of {source}, which {why}",
                    peer.name
                );
                continue;
            }
            match ask(
                &peer.link,
                Request::MirrorGone {
                    repo: source.clone(),
                },
            ) {
                Ok(_) => drop(peer.repos.lock().unwrap().remove(&source)),
                Err(Sent::Closed) => {
                    self.left(&peer.link);
                    return;
                }
                Err(Sent::Failed(reason)) => eprintln!(
                    "tether hub: {} kept its copy of {source}, which the server no longer has: {reason}",
                    peer.name
                ),
            }
        }
    }

    /// Records what a look at the roots found, once each repository it
    /// found has been read, or failed to be.
    pub fn walked(&self, walk: Walk) {
        *self.walked.0.lock().unwrap() = Some(walk);
        self.walked.1.notify_all();
    }

    /// Forgets a laptop that left.
    pub fn left(&self, link: &Arc<Link>) {
        self.peers
            .lock()
            .unwrap()
            .retain(|peer| !Arc::ptr_eq(&peer.link, link));
    }

    /// Records a repository as just read, and sends it to every laptop
    /// with the mirror on when it changed.
    pub fn publish(self: &Arc<Self>, source: Source) {
        let key = source.repo.source.clone();
        {
            let mut repos = self.repos.lock().unwrap();
            if repos.get(&key).is_some_and(|held| **held == source) {
                return;
            }
            repos.insert(key.clone(), Arc::new(source));
        }
        let trees: BTreeSet<String> = self
            .repos
            .lock()
            .unwrap()
            .values()
            .flat_map(|source| source.repo.trees.iter().map(|tree| tree.path.clone()))
            .collect();
        if let Some(watcher) = self.files.get() {
            watcher.trees(&trees.iter().map(PathBuf::from).collect());
        }
        if let Some(watcher) = self.folders.get() {
            watcher.folders(
                trees
                    .iter()
                    .flat_map(|tree| {
                        self.templates
                            .iter()
                            .map(move |template| (super::folder(template, tree), tree.clone()))
                    })
                    .collect(),
            );
        }
        for peer in self.on() {
            self.kick(&peer, &key);
        }
    }

    /// The laptops with the mirror on.
    fn on(&self) -> Vec<Arc<Peer>> {
        self.peers
            .lock()
            .unwrap()
            .iter()
            .filter(|peer| peer.off.is_none())
            .cloned()
            .collect()
    }

    /// Whether a laptop is handing `tree` back now, so the hub's own writes
    /// to it are not watched for.
    fn applying(&self, tree: &str) -> bool {
        self.peers
            .lock()
            .unwrap()
            .iter()
            .any(|peer| peer.applying.lock().unwrap().contains(tree))
    }

    /// The laptops with the mirror on that did not take over `tree`, which
    /// its changes go to.
    fn sending(&self, tree: &str) -> Vec<Arc<Peer>> {
        self.on()
            .into_iter()
            .filter(|peer| !peer.writes_tree(tree))
            .collect()
    }

    /// Sends what a burst of saves in `tree` touched, by paths in it, to
    /// every laptop with the mirror on.
    pub fn saved(self: &Arc<Self>, tree: &Path, touched: BTreeSet<PathBuf>) {
        let Some(key) = tree.to_str() else {
            return;
        };
        if self.applying(key) {
            return;
        }
        for peer in self.sending(key) {
            peer.files
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default()
                .pending
                .extend(touched.iter().cloned());
            self.kick_files(&peer, key);
        }
    }

    /// Marks `tree`'s files as perhaps missing on every laptop, as when its
    /// watches were made afresh, and catches each laptop's copy up once
    /// what is crossing now has.
    pub fn stale(self: &Arc<Self>, tree: &Path) {
        let Some(key) = tree.to_str() else {
            return;
        };
        if self.applying(key) {
            return;
        }
        for peer in self.sending(key) {
            peer.files
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default()
                .stale = true;
            self.catch_up_later(&peer, key);
        }
    }

    /// Catches `peer`'s copy of `tree` up once what is crossing now has.
    fn catch_up_later(self: &Arc<Self>, peer: &Arc<Peer>, tree: &str) {
        peer.files
            .lock()
            .unwrap()
            .entry(tree.to_owned())
            .or_default()
            .caught_up = false;
        self.kick_files(peer, tree);
    }

    /// The repository whose tree `tree` is, when `peer` has its copy of the
    /// tree in place, which files are written into, and did not take it
    /// over.
    fn placed(&self, peer: &Peer, tree: &str) -> Option<Arc<Source>> {
        if peer.writes_tree(tree) {
            return None;
        }
        let source = self
            .repos
            .lock()
            .unwrap()
            .values()
            .find(|source| source.repo.trees.iter().any(|t| t.path == tree))
            .cloned()?;
        let repos = peer.repos.lock().unwrap();
        let sync = repos.get(&source.repo.source)?;
        sync.trees
            .iter()
            .any(|copy| copy.path == tree && copy.state == TreeState::InStep)
            .then_some(source)
    }

    /// Catches `peer`'s copy of `tree` up, or sends its pending files, on a
    /// thread of its own, unless a batch of them is crossing already, or
    /// its copy of the tree is not in place yet, in which case they wait
    /// for it.
    fn kick_files(self: &Arc<Self>, peer: &Arc<Peer>, tree: &str) {
        if self.placed(peer, tree).is_none() {
            return;
        }
        let mut files = peer.files.lock().unwrap();
        let state = files.entry(tree.to_owned()).or_default();
        if state.busy || (state.caught_up && state.pending.is_empty()) {
            return;
        }
        state.busy = true;
        let (server, peer, tree) = (Arc::clone(self), Arc::clone(peer), tree.to_owned());
        thread::spawn(move || server.work_files(&peer, &tree));
    }

    fn work_files(self: &Arc<Self>, peer: &Arc<Peer>, tree: &str) {
        let _charge = Charge::start();
        loop {
            let source = self.placed(peer, tree);
            let (source, touched, catching_up) = {
                let mut files = peer.files.lock().unwrap();
                let state = files.entry(tree.to_owned()).or_default();
                match source {
                    // It covers every file saved before it, so the saves
                    // waiting go with it.
                    Some(source) if !state.caught_up => {
                        (source, std::mem::take(&mut state.pending), true)
                    }
                    Some(source) if !state.pending.is_empty() => {
                        (source, std::mem::take(&mut state.pending), false)
                    }
                    _ => {
                        state.busy = false;
                        return;
                    }
                }
            };
            if catching_up {
                let caught_up = self.catch_up(peer, &source, tree);
                let mut files = peer.files.lock().unwrap();
                let state = files.entry(tree.to_owned()).or_default();
                match caught_up {
                    Ok(true) => {
                        state.caught_up = true;
                        state.stale = false;
                        continue;
                    }
                    // The copy's HEAD is not the server's yet: the update on
                    // its way kicks this again once it applies.
                    Ok(false) => {
                        state.pending.extend(touched);
                        state.busy = false;
                        return;
                    }
                    // The next save or update kicks this again, so a laptop
                    // that keeps failing is not asked again and again at once.
                    Err(Sent::Failed(reason)) => {
                        eprintln!(
                            "tether hub: catching {} up on {tree} failed: {reason}",
                            peer.name
                        );
                        state.stale = true;
                        state.pending.extend(touched);
                        state.busy = false;
                        return;
                    }
                    Err(Sent::Closed) => {
                        state.busy = false;
                        drop(files);
                        self.left(&peer.link);
                        return;
                    }
                }
            }
            let sent = |under: &str| self.sent_under(peer, tree, under);
            let result = files::plan(Path::new(tree), &touched, &sent)
                .map_err(Sent::from)
                .and_then(|plan| self.send_files(peer, &source, tree, plan));
            match result {
                Ok(()) => {}
                Err(Sent::Closed) => {
                    if let Some(state) = peer.files.lock().unwrap().get_mut(tree) {
                        state.busy = false;
                    }
                    self.left(&peer.link);
                    return;
                }
                Err(Sent::Failed(reason)) => {
                    eprintln!(
                        "tether hub: the mirror of {tree}'s files to {} failed: {reason}",
                        peer.name
                    );
                    // Caught up in the next round.
                    if let Some(state) = peer.files.lock().unwrap().get_mut(tree) {
                        state.stale = true;
                        state.caught_up = false;
                    }
                }
            }
        }
    }

    /// Catches `peer`'s copy of `tree` up with the server's: asks what it
    /// holds, starts its folders' first copies from that, and sends each of
    /// its files that differs. False when the copy's HEAD is not the
    /// server's yet.
    fn catch_up(
        self: &Arc<Self>,
        peer: &Arc<Peer>,
        source: &Source,
        tree: &str,
    ) -> Result<bool, Sent> {
        let slot = peer.slots.take();
        let asked = ask(
            &peer.link,
            Request::MirrorManifest {
                repo: source.repo.source.clone(),
                tree: tree.to_owned(),
            },
        );
        drop(slot);
        let manifest = match asked {
            Ok(Ack {
                manifest: Some(manifest),
                ..
            }) => manifest,
            Err(Sent::Closed) => return Err(Sent::Closed),
            failed => {
                // Its folders go as a first copy knowing nothing of what it
                // holds, rather than not at all.
                self.first_copies(peer, tree, None);
                return Err(match failed {
                    Err(err) => err,
                    Ok(_) => Sent::Failed("the laptop did not say what it holds".into()),
                });
            }
        };
        self.first_copies(peer, tree, Some(&manifest.folders));
        // Only paths inside the tree, never through a link, so the hub
        // never reads outside it on the laptop's word.
        let holds: BTreeMap<String, Option<Held>> = manifest
            .files
            .into_iter()
            .filter(|file| {
                plain(&file.path) && !super::through_link(Path::new(tree), Path::new(&file.path))
            })
            .map(|file| (file.path, file.held))
            .collect();
        let Some(plan) = files::catch_up(Path::new(tree), &manifest.head, &holds)? else {
            return Ok(false);
        };
        // What the copy holds now, so a file saved again as it is there is
        // not sent again.
        if let Some(state) = peer.files.lock().unwrap().get_mut(tree) {
            state.sent = holds
                .into_iter()
                .filter_map(|(path, held)| Some((path, held?)))
                .collect();
        }
        self.send_files(peer, source, tree, plan)?;
        // Only the time the laptop shows, so its files are caught up all
        // the same when it is not recorded.
        let recorded = ask(
            &peer.link,
            Request::MirrorCaughtUp {
                repo: source.repo.source.clone(),
                tree: tree.to_owned(),
            },
        );
        match recorded {
            Ok(_) => {}
            Err(Sent::Closed) => return Err(Sent::Closed),
            Err(Sent::Failed(reason)) => eprintln!(
                "tether hub: {} did not record when {tree} caught up: {reason}",
                peer.name
            ),
        }
        Ok(true)
    }

    /// The files `peer` was sent at `under` in `tree`, or below it.
    fn sent_under(&self, peer: &Peer, tree: &str, under: &str) -> Vec<String> {
        let files = peer.files.lock().unwrap();
        let Some(state) = files.get(tree) else {
            return Vec::new();
        };
        let below = format!("{under}/");
        let mut paths: Vec<String> = state
            .sent
            .range(below.clone()..)
            .take_while(|(path, _)| path.starts_with(&below))
            .map(|(path, _)| path.clone())
            .collect();
        if state.sent.contains_key(under) {
            paths.push(under.to_owned());
        }
        paths
    }

    /// Sends `plan`'s removals, then its files, in batches, leaving out a
    /// file `peer` already holds as it is.
    fn send_files(
        &self,
        peer: &Peer,
        source: &Source,
        tree: &str,
        plan: files::Plan,
    ) -> Result<(), Sent> {
        let mut batch = Batch::default();
        for path in plan.removed {
            // A path counts too, so removing a folder of many files still
            // crosses in messages under the link's limit.
            if batch.size + path.len() > BATCH && !batch.changes.is_empty() {
                self.send_batch(peer, source, tree, std::mem::take(&mut batch))?;
            }
            batch.size += path.len();
            batch.changes.push(Change::Removed { path: path.clone() });
            batch.sent.push((path, None));
        }
        for (path, size) in plan.saved {
            if size > LARGE && !batch.changes.is_empty() {
                self.send_batch(peer, source, tree, std::mem::take(&mut batch))?;
            }
            let (change, held) = match files::read(Path::new(tree), &path) {
                Ok(Loaded::Change(change, held)) => (change, held),
                // Its removal is in the next burst.
                Ok(Loaded::Gone) => continue,
                Ok(Loaded::TooLarge) => {
                    if let Some(state) = peer.files.lock().unwrap().get_mut(tree) {
                        state.skipped.insert(path);
                    }
                    continue;
                }
                Err(err) => {
                    eprintln!("tether hub: the mirror could not read a file: {err:#}");
                    continue;
                }
            };
            let holds = peer
                .files
                .lock()
                .unwrap()
                .get(tree)
                .and_then(|state| state.sent.get(&path))
                == Some(&held);
            if holds {
                continue;
            }
            let size = path.len() + compressed(&change);
            if batch.size + size > BATCH && !batch.changes.is_empty() {
                self.send_batch(peer, source, tree, std::mem::take(&mut batch))?;
            }
            batch.size += size;
            batch.changes.push(change);
            batch.sent.push((path, Some(held)));
        }
        if !batch.changes.is_empty() {
            self.send_batch(peer, source, tree, batch)?;
        }
        Ok(())
    }

    fn send_batch(
        &self,
        peer: &Peer,
        source: &Source,
        tree: &str,
        batch: Batch,
    ) -> Result<(), Sent> {
        let slot = peer.slots.take();
        ask(
            &peer.link,
            Request::MirrorFiles {
                repo: source.repo.source.clone(),
                tree: tree.to_owned(),
                changes: batch.changes,
            },
        )?;
        drop(slot);
        {
            let mut files = peer.files.lock().unwrap();
            let state = files.entry(tree.to_owned()).or_default();
            for (path, held) in batch.sent {
                state.skipped.remove(&path);
                match held {
                    Some(held) => state.sent.insert(path, held),
                    None => state.sent.remove(&path),
                };
            }
        }
        let _held = self.taken.0.lock().unwrap();
        self.taken.1.notify_all();
        Ok(())
    }

    /// Sends what a burst of changes in `folder`, a folder of `tree`
    /// outside it, touched, by paths in it, to every laptop with the
    /// mirror on, `fresh` naming those made or renamed in.
    pub fn logged(
        self: &Arc<Self>,
        tree: &str,
        folder: &Path,
        touched: BTreeSet<PathBuf>,
        fresh: BTreeSet<PathBuf>,
    ) {
        let Some(key) = folder.to_str() else {
            return;
        };
        if self.applying(tree) {
            return;
        }
        for peer in self.sending(tree) {
            {
                let mut folders = peer.folders.lock().unwrap();
                let state = folders
                    .entry(key.to_owned())
                    .or_insert_with(|| Folder::new(tree));
                state.pending.extend(touched.iter().cloned());
                state.fresh.extend(fresh.iter().cloned());
            }
            self.kick_folder(&peer, key);
        }
    }

    /// Marks `folder`, a folder of `tree`, as perhaps missing files on
    /// every laptop, as when its changes may have gone unseen, and catches
    /// each laptop's copy of the tree up, which reads it whole again.
    pub fn relist(self: &Arc<Self>, tree: &str, folder: &Path) {
        let Some(key) = folder.to_str() else {
            return;
        };
        if self.applying(tree) {
            return;
        }
        for peer in self.sending(tree) {
            peer.folders
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_insert_with(|| Folder::new(tree))
                .stale = true;
            self.catch_up_later(&peer, tree);
        }
    }

    /// Starts `peer`'s first copy of each of `tree`'s folders, from
    /// `holding`, what the laptop said it holds in them: each file it holds
    /// as the server does is left out, a growing one is sent from the
    /// length it has, and each the server has not is removed. With `None`,
    /// as when the laptop could not say, each file it is not known to hold
    /// goes, and a growing one is asked about.
    fn first_copies(self: &Arc<Self>, peer: &Arc<Peer>, tree: &str, holding: Option<&[Holding]>) {
        for template in &self.templates {
            let folder = super::folder(template, tree);
            let Some(key) = folder.to_str() else {
                continue;
            };
            let seed = holding.map(|holding| {
                let kept = holding
                    .iter()
                    .find(|held| held.folder == key)
                    .map_or(&[][..], |held| held.files.as_slice());
                seed(&folder, kept)
            });
            {
                let mut folders = peer.folders.lock().unwrap();
                let state = folders
                    .entry(key.to_owned())
                    .or_insert_with(|| Folder::new(tree));
                state.pending.insert(PathBuf::new());
                state.first = true;
                if let Some(seed) = seed {
                    state.sent = seed.sent;
                    state.fresh.extend(seed.fresh);
                    state.pending.extend(seed.touched);
                }
            }
            self.kick_folder(peer, key);
        }
    }

    /// Sends `folder`'s pending changes to `peer` on a thread of its own,
    /// unless a batch of them is crossing already, or its tree is not in
    /// place there yet, in which case they wait for it.
    fn kick_folder(self: &Arc<Self>, peer: &Arc<Peer>, folder: &str) {
        let mut folders = peer.folders.lock().unwrap();
        let Some(state) = folders.get_mut(folder) else {
            return;
        };
        if state.busy || state.pending.is_empty() || self.placed(peer, &state.tree).is_none() {
            return;
        }
        state.busy = true;
        let (server, peer, folder) = (Arc::clone(self), Arc::clone(peer), folder.to_owned());
        thread::spawn(move || server.work_folder(&peer, &folder));
    }

    fn work_folder(self: &Arc<Self>, peer: &Arc<Peer>, folder: &str) {
        let _charge = Charge::start();
        loop {
            let (source, tree, touched, fresh, first) = {
                let mut folders = peer.folders.lock().unwrap();
                let Some(state) = folders.get_mut(folder) else {
                    return;
                };
                let source = self.placed(peer, &state.tree);
                match source {
                    Some(source) if !state.pending.is_empty() => (
                        source,
                        state.tree.clone(),
                        std::mem::take(&mut state.pending),
                        std::mem::take(&mut state.fresh),
                        std::mem::replace(&mut state.first, false),
                    ),
                    _ => {
                        state.busy = false;
                        return;
                    }
                }
            };
            let since = first.then(|| SystemTime::now() - folders::FIRST);
            let sent = |under: &str| self.folder_sent_under(peer, folder, under);
            let plan = folders::plan(Path::new(folder), &touched, &fresh, since, &sent);
            let to = Unit {
                source: &source.repo.source,
                tree: &tree,
                folder,
            };
            match self.send_folder(peer, &to, plan) {
                Ok(()) => {
                    if first && let Some(state) = peer.folders.lock().unwrap().get_mut(folder) {
                        state.stale = false;
                    }
                }
                Err(Sent::Closed) => {
                    if let Some(state) = peer.folders.lock().unwrap().get_mut(folder) {
                        state.busy = false;
                    }
                    self.left(&peer.link);
                    return;
                }
                Err(Sent::Failed(reason)) => {
                    eprintln!(
                        "tether hub: the mirror of {folder} to {} failed: {reason}",
                        peer.name
                    );
                    if let Some(state) = peer.folders.lock().unwrap().get_mut(folder) {
                        state.stale = true;
                    }
                    // A first copy that failed waits for the tree's next
                    // catch-up, so a laptop that keeps failing is not sent
                    // it again and again.
                    if !first {
                        self.catch_up_later(peer, &tree);
                    }
                }
            }
        }
    }

    /// The files `peer` was sent at `under` in `folder`, or below it.
    fn folder_sent_under(&self, peer: &Peer, folder: &str, under: &str) -> Vec<String> {
        let folders = peer.folders.lock().unwrap();
        let Some(state) = folders.get(folder) else {
            return Vec::new();
        };
        if under.is_empty() {
            return state.sent.keys().cloned().collect();
        }
        let below = format!("{under}/");
        let mut paths: Vec<String> = state
            .sent
            .range(below.clone()..)
            .take_while(|(path, _)| path.starts_with(&below))
            .map(|(path, _)| path.clone())
            .collect();
        if state.sent.contains_key(under) {
            paths.push(under.to_owned());
        }
        paths
    }

    /// What `peer` holds of the file at `path` in `folder`, as last known.
    fn holds(&self, peer: &Peer, folder: &str, path: &str) -> Option<Holds> {
        peer.folders
            .lock()
            .unwrap()
            .get(folder)
            .and_then(|state| state.sent.get(path))
            .copied()
    }

    /// Sends `plan`'s removals, then its files, in batches: a growing file
    /// from the length the laptop holds, any other whole unless the laptop
    /// holds it as it is.
    fn send_folder(&self, peer: &Peer, to: &Unit, plan: folders::Plan) -> Result<(), Sent> {
        let mut batch = FolderBatch::default();
        for path in plan.removed {
            if batch.size + path.len() > BATCH && !batch.changes.is_empty() {
                self.send_folder_batch(peer, to, std::mem::take(&mut batch))?;
            }
            batch.size += path.len();
            batch.changes.push(Change::Removed { path: path.clone() });
            batch.sent.push((path, None));
        }
        for found in plan.files {
            if found.size > LARGE && !batch.changes.is_empty() {
                self.send_folder_batch(peer, to, std::mem::take(&mut batch))?;
            }
            if super::grows(&found.path) {
                self.send_growth(peer, to, &found, &mut batch)?;
                continue;
            }
            let (change, held) = match files::read(Path::new(to.folder), &found.path) {
                Ok(Loaded::Change(change @ Change::File { .. }, held)) => (change, held),
                // Gone since, or a link, which neither Claude nor keel
                // writes there.
                Ok(Loaded::Change(..) | Loaded::Gone) => continue,
                Ok(Loaded::TooLarge) => {
                    if let Some(state) = peer.folders.lock().unwrap().get_mut(to.folder) {
                        state.skipped.insert(found.path);
                    }
                    continue;
                }
                Err(err) => {
                    eprintln!("tether hub: the mirror could not read a file: {err:#}");
                    continue;
                }
            };
            if self.holds(peer, to.folder, &found.path) == Some(Holds::Whole(held)) {
                continue;
            }
            let size = found.path.len() + compressed(&change);
            if batch.size + size > BATCH && !batch.changes.is_empty() {
                self.send_folder_batch(peer, to, std::mem::take(&mut batch))?;
            }
            batch.size += size;
            batch.changes.push(change);
            batch.sent.push((found.path, Some(Holds::Whole(held))));
        }
        if !batch.changes.is_empty() {
            self.send_folder_batch(peer, to, batch)?;
        }
        Ok(())
    }

    /// Adds what the laptop lacks of the growing file `found` to `batch`,
    /// sending batches as they fill: the whole lines past the length its
    /// copy has, or the file whole, in pieces, when it is fresh or its
    /// copy is longer. A file the hub knows nothing of is asked about with
    /// an empty append at its length, which the laptop answers with its
    /// own when they differ.
    fn send_growth(
        &self,
        peer: &Peer,
        to: &Unit,
        found: &Found,
        batch: &mut FolderBatch,
    ) -> Result<(), Sent> {
        let full = Path::new(to.folder).join(&found.path);
        let Some(end) = folders::whole_lines(&full)? else {
            return Ok(());
        };
        let held = match self.holds(peer, to.folder, &found.path) {
            _ if found.fresh => None,
            Some(Holds::Len(len)) if len <= end => Some(len),
            Some(Holds::Len(_) | Holds::Whole(_)) => None,
            None => {
                let size = found.path.len();
                if batch.size + size > BATCH && !batch.changes.is_empty() {
                    self.send_folder_batch(peer, to, std::mem::take(batch))?;
                }
                batch.size += size;
                batch.changes.push(Change::Append {
                    path: found.path.clone(),
                    offset: end,
                    data: Blob(folders::pack(&[]).map_err(anyhow::Error::from)?),
                });
                batch.sent.push((found.path.clone(), Some(Holds::Len(end))));
                return Ok(());
            }
        };
        // None: the copy is replaced, the first piece put in its place whole.
        let mut at = held.unwrap_or(0);
        let mut whole = held.is_none();
        while at < end || whole {
            let Some(bytes) = folders::piece(&full, at, end)? else {
                return Ok(());
            };
            let len = bytes.len() as u64;
            let data = Blob(folders::pack(&bytes).map_err(anyhow::Error::from)?);
            let size = found.path.len() + data.0.len();
            if batch.size + size > BATCH && !batch.changes.is_empty() {
                let refused = self.send_folder_batch(peer, to, std::mem::take(batch))?;
                // Its copy is not the length it was sent for, so the rest
                // waits for the next round, from the length it has.
                if refused.contains(&found.path) {
                    return Ok(());
                }
            }
            batch.size += size;
            batch.changes.push(if whole {
                Change::File {
                    path: found.path.clone(),
                    data,
                    exec: false,
                }
            } else {
                Change::Append {
                    path: found.path.clone(),
                    offset: at,
                    data,
                }
            });
            at += len;
            whole = false;
            batch.sent.push((found.path.clone(), Some(Holds::Len(at))));
            if len == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Sends a batch, records what the laptop now holds, and returns the
    /// paths of the appends it did not apply, which go again from the
    /// length it has.
    fn send_folder_batch(
        &self,
        peer: &Peer,
        to: &Unit,
        batch: FolderBatch,
    ) -> Result<BTreeSet<String>, Sent> {
        let slot = peer.slots.take();
        let result = ask(
            &peer.link,
            Request::MirrorFolder {
                repo: to.source.to_owned(),
                tree: to.tree.to_owned(),
                folder: to.folder.to_owned(),
                changes: batch.changes,
            },
        );
        drop(slot);
        let mut folders = peer.folders.lock().unwrap();
        let Some(state) = folders.get_mut(to.folder) else {
            return result.map(|_| BTreeSet::new());
        };
        let ack = match result {
            Ok(ack) => ack,
            Err(err) => {
                // What the laptop holds of each is no longer known, so each
                // is asked about when it next changes.
                for (path, _) in batch.sent {
                    state.sent.remove(&path);
                }
                return Err(err);
            }
        };
        for (path, holds) in batch.sent {
            state.skipped.remove(&path);
            match holds {
                Some(holds) => state.sent.insert(path, holds),
                None => state.sent.remove(&path),
            };
        }
        let mut refused = BTreeSet::new();
        for Length { path, len } in ack.lengths {
            state.sent.insert(path.clone(), Holds::Len(len));
            state.pending.insert(PathBuf::from(&path));
            refused.insert(path);
        }
        Ok(refused)
    }

    /// Answers `tether bench`'s probe once a laptop with the mirror on holds
    /// the file at `path` with `hash`, or says none did in time.
    pub fn probe(&self, path: &str, hash: &Hash) -> Ack {
        let deadline = Instant::now()
            + Request::MirrorProbe {
                path: String::new(),
                hash: [0; 32],
            }
            .timeout();
        let file = Path::new(path);
        let mut taken = self.taken.0.lock().unwrap();
        loop {
            let peers = self.on();
            if peers.is_empty() {
                return Ack::error("no connected laptop has the mirror on");
            }
            for peer in &peers {
                let files = peer.files.lock().unwrap();
                let holds = files.iter().any(|(tree, state)| {
                    file.strip_prefix(tree)
                        .ok()
                        .and_then(Path::to_str)
                        .and_then(|rel| state.sent.get(rel))
                        .is_some_and(|held| held.hash == *hash)
                });
                if holds {
                    return Ack {
                        laptop: Some(peer.name.clone()),
                        ..Ack::ok()
                    };
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ack::error("no laptop with the mirror on had the probe within 5 s");
            }
            taken = self.taken.1.wait_timeout(taken, left).unwrap().0;
        }
    }

    /// The sources of every repository last read.
    pub fn sources(&self) -> Vec<String> {
        self.repos.lock().unwrap().keys().cloned().collect()
    }

    /// A repository as last read.
    pub fn source(&self, key: &str) -> Option<Arc<Source>> {
        self.repos.lock().unwrap().get(key).cloned()
    }

    /// Sends `key` to `peer` on a thread of its own, or, when one is
    /// already crossing, once it has; never when `peer` took over a tree
    /// of it.
    fn kick(self: &Arc<Self>, peer: &Arc<Peer>, key: &str) {
        if peer.writes_repo(key) {
            return;
        }
        let mut repos = peer.repos.lock().unwrap();
        let sync = repos.entry(key.to_owned()).or_default();
        sync.dirty = true;
        if sync.busy {
            return;
        }
        sync.busy = true;
        let (server, peer, key) = (Arc::clone(self), Arc::clone(peer), key.to_owned());
        thread::spawn(move || server.work(&peer, &key));
    }

    fn work(self: &Arc<Self>, peer: &Arc<Peer>, key: &str) {
        let _charge = Charge::start();
        loop {
            let (haves, sent) = {
                let mut repos = peer.repos.lock().unwrap();
                let sync = repos.entry(key.to_owned()).or_default();
                if !sync.dirty {
                    sync.busy = false;
                    return;
                }
                sync.dirty = false;
                (sync.haves.clone(), sync.sent.clone())
            };
            let Some(source) = self.source(key) else {
                continue;
            };
            if sent.as_ref() == Some(&source) {
                continue;
            }
            let result = send(peer, &source, &haves);
            let mut repos = peer.repos.lock().unwrap();
            let sync = repos.entry(key.to_owned()).or_default();
            match result {
                Ok(trees) => {
                    sync.haves = source.tips();
                    sync.sent = Some(Arc::clone(&source));
                    sync.trees = trees;
                    drop(repos);
                    // A tree just put in place there catches up now, which
                    // starts its folders' first copies, and the files saved
                    // before it was go with it.
                    for tree in &source.repo.trees {
                        self.kick_files(peer, &tree.path);
                    }
                    continue;
                }
                Err(Sent::Closed) => {
                    sync.busy = false;
                    drop(repos);
                    self.left(&peer.link);
                    return;
                }
                Err(Sent::Failed(reason)) => {
                    eprintln!(
                        "tether hub: the mirror of {key} to {} failed: {reason}",
                        peer.name
                    );
                    // What the laptop holds is no longer known, so the next
                    // update sends the repository whole.
                    sync.haves.clear();
                    sync.sent = None;
                    sync.trees = source
                        .repo
                        .trees
                        .iter()
                        .map(|tree| TreeStatus::of(tree, TreeState::Failed(reason.clone())))
                        .collect();
                }
            }
        }
    }

    /// One ack per laptop the hub asked about the mirror, for `tether
    /// mirror status` on the server, or one saying there is none.
    pub fn status(&self) -> Vec<Ack> {
        let peers: Vec<Arc<Peer>> = self.peers.lock().unwrap().clone();
        if peers.is_empty() {
            return vec![Ack::error(if self.roots.iter().any(|root| root.is_dir()) {
                "no connected laptop has been asked about the mirror".to_owned()
            } else {
                format!("no mirror roots on this server: {}", roots(&self.roots))
            })];
        }
        peers.iter().map(|peer| self.report(peer)).collect()
    }

    /// The ack for the laptop on `link`, for `tether mirror status` there.
    pub fn status_for(&self, link: &Arc<Link>) -> Ack {
        let peer = self
            .peers
            .lock()
            .unwrap()
            .iter()
            .find(|peer| Arc::ptr_eq(&peer.link, link))
            .cloned();
        match peer {
            Some(peer) => self.report(&peer),
            None => Ack::error(format!(
                "the server has no trees to send under its mirror roots, {}",
                roots(&self.roots)
            )),
        }
    }

    /// The trees the laptop on `link` took over, for `tether status` on the
    /// server.
    pub fn writing_for(&self, link: &Arc<Link>) -> Vec<Writing> {
        self.peers
            .lock()
            .unwrap()
            .iter()
            .find(|peer| Arc::ptr_eq(&peer.link, link))
            .map(|peer| peer.writing.lock().unwrap().clone())
            .unwrap_or_default()
    }

    /// The laptop on `link`, once the hub asked it about the mirror.
    fn peer(&self, link: &Arc<Link>) -> Option<Arc<Peer>> {
        self.peers
            .lock()
            .unwrap()
            .iter()
            .find(|peer| Arc::ptr_eq(&peer.link, link))
            .cloned()
    }

    /// Records every tree the laptop on `link` writes now, as it took more
    /// over while joined, or handed some back; from then nothing of those
    /// it writes is sent, and what is crossing stops at its next batch.
    /// Each tree it handed back, and each it was handing back, is caught
    /// up on every laptop it goes to, as the hub did not watch it while it
    /// wrote the laptop's version in; and each repository it no longer
    /// writes any tree of is sent to it again.
    pub fn taken_over(self: &Arc<Self>, link: &Arc<Link>, writing: Vec<Writing>) -> Ack {
        let Some(peer) = self.peer(link) else {
            return Ack::error("the server's mirror has not asked this laptop about the mirror");
        };
        let was = std::mem::replace(&mut *peer.writing.lock().unwrap(), writing);
        let applied = std::mem::take(&mut *peer.applying.lock().unwrap());
        let released: Vec<Writing> = was
            .into_iter()
            .filter(|tree| !peer.writes_tree(&tree.tree))
            .collect();
        let trees: BTreeSet<&str> = released
            .iter()
            .map(|tree| tree.tree.as_str())
            .chain(applied.iter().map(String::as_str))
            .collect();
        for tree in trees {
            for to in self.sending(tree) {
                self.catch_up_later(&to, tree);
            }
        }
        let repos: BTreeSet<&str> = released.iter().map(|tree| tree.repo.as_str()).collect();
        for repo in repos {
            self.kick(&peer, repo);
        }
        Ack::ok()
    }

    /// Answers a request of a handback from the laptop on `link`, for a
    /// repository and its trees it took over or made, never another.
    pub fn handback(self: &Arc<Self>, link: &Arc<Link>, request: Request) -> Ack {
        let Some(peer) = self.peer(link) else {
            return Ack::error("the server's mirror has not asked this laptop about the mirror");
        };
        let result = match request {
            Request::MirrorCompare {
                repo,
                branches,
                trees,
                made,
            } => landing::compare_ok(&branches, &trees, &made)
                .and_then(|()| self.giving(&peer, &repo, &[]))
                .and_then(|source| {
                    // Each handback begins with a compare, so what one that
                    // stopped part way left here goes.
                    landing::forget(&repo)?;
                    let branches = landing::tips(&source.dir, &branches)?;
                    let trees = trees
                        .iter()
                        .map(|since| {
                            if peer.writes_tree(&since.tree) {
                                landing::stood(&source, since, &self.templates)
                            } else {
                                landing::missing(&since.tree, "this laptop did not take it over")
                            }
                        })
                        .collect();
                    let made = made
                        .into_iter()
                        // A tree the server has, whoever writes it, was not
                        // made on the laptop.
                        .filter(|tree| !source.has_tree(tree))
                        .map(|tree| Place {
                            taken: self.taken(&source, &tree),
                            tree,
                        })
                        .collect();
                    Ok(Ack {
                        handback: Some(Box::new(Handback {
                            compared: Some(Compared {
                                branches,
                                trees,
                                made,
                            }),
                            handed: Vec::new(),
                        })),
                        ..Ack::ok()
                    })
                }),
            Request::MirrorPiece { repo, offset, data } => self
                .giving(&peer, &repo, &[])
                .and_then(|_| super::laptop::write_piece(&landing::spool(&repo)?, offset, &data.0))
                .map(|()| Ack::ok()),
            Request::MirrorReturn {
                repo,
                bundle,
                moves,
                trees,
                made,
            } => {
                let paths: Vec<&str> = trees.iter().map(|tree| tree.tree.as_str()).collect();
                landing::return_ok(&moves, &trees, &made)
                    .and_then(|()| self.giving(&peer, &repo, &paths))
                    .and_then(|source| {
                        let spool = landing::spool(&repo)?;
                        if bundle > 0 {
                            let len = fs::metadata(&spool).map(|meta| meta.len()).unwrap_or(0);
                            if len != bundle {
                                anyhow::bail!("the bundle has {len} of its {bundle} bytes here");
                            }
                        }
                        // What it writes the hub does not watch for until the
                        // laptop says it is done.
                        peer.applying.lock().unwrap().extend(
                            paths
                                .iter()
                                .map(|path| (*path).to_owned())
                                .chain(made.iter().map(|tree| tree.tree.clone())),
                        );
                        let given = landing::give_back(
                            &source,
                            &repo,
                            (bundle > 0).then_some(spool.as_path()),
                            &moves,
                            &trees,
                            &made,
                            &self.templates,
                            &self.ground(),
                        );
                        let _ = landing::forget(&repo);
                        let given = given?;
                        // The laptop writes each tree it made until it says
                        // otherwise, as it does those it took over, so the hub
                        // sends nothing of them meanwhile and its next compare
                        // says how they stand.
                        {
                            let mut writing = peer.writing.lock().unwrap();
                            for tree in &made {
                                if !writing.iter().any(|w| w.tree == tree.tree) {
                                    writing.push(Writing {
                                        repo: repo.clone(),
                                        tree: tree.tree.clone(),
                                    });
                                }
                            }
                        }
                        // Read again as a walk would, so what the hub sends
                        // from now, first of all once the laptop says it is
                        // done, names the branches and HEADs that just moved.
                        super::watch::publish(self, &source.dir);
                        let handed = given
                            .into_iter()
                            .map(|(tree, saved)| Handed {
                                tree,
                                left: None,
                                saved,
                            })
                            .collect();
                        Ok(Ack {
                            handback: Some(Box::new(Handback {
                                compared: None,
                                handed,
                            })),
                            ..Ack::ok()
                        })
                    })
            }
            Request::MirrorFiles {
                repo,
                tree,
                changes,
            } => self
                .holding(&peer, &repo, &tree)
                .and_then(|_| {
                    let held = landing::Held::Files(changes);
                    landing::hold(&repo, &tree, &held, &self.templates)
                })
                .map(|()| Ack::ok()),
            Request::MirrorFolder {
                repo,
                tree,
                folder,
                changes,
            } => self
                .holding(&peer, &repo, &tree)
                .and_then(|_| {
                    let held = landing::Held::Folder { folder, changes };
                    landing::hold(&repo, &tree, &held, &self.templates)
                })
                .map(|()| Ack::ok()),
            _ => Err(anyhow::anyhow!(
                "the server does not take this request from the laptop"
            )),
        };
        result.unwrap_or_else(|err| Ack::error(format!("{err:#}")))
    }

    /// The repository `repo`, when `peer` took over a tree of it and each
    /// of `trees`, which must be trees of it under the roots.
    fn giving(&self, peer: &Peer, repo: &str, trees: &[&str]) -> Result<Arc<Source>> {
        if !peer.writes_repo(repo) {
            anyhow::bail!("this laptop took over no tree of {repo}");
        }
        // A laptop that hands back as soon as it joins may ask before the
        // hub's first look at the roots is done.
        let walked = self.walked.0.lock().unwrap();
        drop(
            self.walked
                .1
                .wait_timeout_while(walked, WALK, |walked| walked.is_none())
                .unwrap(),
        );
        let source = self
            .source(repo)
            .with_context(|| format!("the server has no tree of {repo} under its mirror roots"))?;
        for tree in trees {
            let taken = peer
                .writing
                .lock()
                .unwrap()
                .iter()
                .any(|writing| writing.tree == *tree && writing.repo == repo);
            if !taken {
                anyhow::bail!("this laptop did not take over {tree}");
            }
            if !source.has_tree(tree) {
                anyhow::bail!("{tree} is not a tree under the server's mirror roots");
            }
        }
        Ok(source)
    }

    /// The repository `repo`, when `peer` took over a tree of it and `tree`
    /// is one of them, or a path the server lacks where a tree `peer` made
    /// can be made, whose files are held until its return.
    fn holding(&self, peer: &Peer, repo: &str, tree: &str) -> Result<Arc<Source>> {
        let source = self.giving(peer, repo, &[])?;
        if source.has_tree(tree) {
            return self.giving(peer, repo, &[tree]);
        }
        if let Some(why) = self.taken(&source, tree) {
            anyhow::bail!("{tree} cannot be made on the server: {why}");
        }
        Ok(source)
    }

    /// What holds `tree` on this server, so a tree of `source` made there on
    /// a laptop cannot be made here; `None` when it is free.
    fn taken(&self, source: &Source, tree: &str) -> Option<String> {
        landing::taken(&source.dir, tree, &self.ground())
    }

    /// Where on this server a laptop may make a tree: inside its home,
    /// below a root, and never inside a tree the mirror knows.
    fn ground(&self) -> landing::Ground<'_> {
        let known = self
            .repos
            .lock()
            .unwrap()
            .values()
            .flat_map(|source| {
                source
                    .repo
                    .trees
                    .iter()
                    .map(|tree| (PathBuf::from(&tree.path), source.repo.source.clone()))
            })
            .collect();
        landing::Ground {
            home: Path::new(&self.home),
            roots: &self.roots,
            known,
        }
    }

    /// Each tree the mirror sends `peer`, and how far behind its copy is.
    fn report(&self, peer: &Peer) -> Ack {
        let mut ack = Ack {
            laptop: Some(peer.name.clone()),
            ..Ack::ok()
        };
        if let Some(off) = &peer.off {
            ack.error = Some(off.clone());
            return ack;
        }
        let sources: Vec<Arc<Source>> = self.repos.lock().unwrap().values().cloned().collect();
        let mut files: HashMap<String, (bool, Vec<String>)> = peer
            .files
            .lock()
            .unwrap()
            .iter()
            .map(|(tree, state)| {
                (
                    tree.clone(),
                    (state.stale, state.skipped.iter().cloned().collect()),
                )
            })
            .collect();
        // A tree's folders count as its files, each left behind by its
        // whole path, as it lies outside the tree.
        for (folder, state) in peer.folders.lock().unwrap().iter() {
            let (stale, skipped) = files.entry(state.tree.clone()).or_default();
            *stale |= state.stale;
            skipped.extend(
                state
                    .skipped
                    .iter()
                    .map(|path| Path::new(folder).join(path).display().to_string()),
            );
        }
        for source in sources {
            let (busy, there) = {
                let repos = peer.repos.lock().unwrap();
                let sync = repos.get(&source.repo.source);
                (
                    sync.is_some_and(|sync| sync.busy),
                    sync.map(|sync| sync.trees.clone()).unwrap_or_default(),
                )
            };
            for tree in &source.repo.trees {
                let copy = there.iter().find(|copy| copy.path == tree.path);
                let state = match copy {
                    _ if peer.writes_tree(&tree.path) => TreeState::TakenOver,
                    Some(copy) if matches!(copy.state, TreeState::Refused(_)) => copy.state.clone(),
                    Some(copy) if copy.oid == tree.oid && copy.branch == tree.branch => {
                        copy.state.clone()
                    }
                    _ if busy => TreeState::Copying,
                    Some(TreeStatus {
                        state: TreeState::Failed(reason),
                        ..
                    }) => TreeState::Failed(reason.clone()),
                    Some(copy) => TreeState::Behind(behind(&source.dir, &copy.oid, &tree.oid)),
                    None => TreeState::Waiting,
                };
                let (stale, skipped) = files.get(&tree.path).cloned().unwrap_or_default();
                ack.trees.push(TreeStatus {
                    stale,
                    skipped,
                    ..TreeStatus::of(tree, state)
                });
            }
        }
        ack
    }
}

/// What a look at the roots found.
#[derive(Clone)]
pub struct Walk {
    /// The git directory of every repository with a tree under the roots.
    pub found: BTreeSet<String>,
    /// Those of them that could not be read.
    pub unread: BTreeSet<String>,
    /// Whether every root was there and read whole, with each tree's
    /// repository found, so a repository not found is one the server no
    /// longer has.
    pub whole: bool,
}

/// What a laptop holds of a folder, from what it said, for its first copy.
#[derive(Default)]
struct Seed {
    /// Each file it holds as the server does, a growing one at the length
    /// it has, since its start is the server's.
    sent: BTreeMap<String, Holds>,
    /// Each growing file whose start is not the server's, so it goes whole.
    fresh: BTreeSet<PathBuf>,
    /// Each file it holds but a whole one it holds as the server does, so
    /// one the server has not is removed, and one older than a first copy
    /// reaches is compared too.
    touched: BTreeSet<PathBuf>,
}

/// What the laptop holds of `folder` by `kept`, each file it said it holds.
fn seed(folder: &Path, kept: &[Kept]) -> Seed {
    let mut seed = Seed::default();
    for file in kept
        .iter()
        .filter(|file| plain(&file.path) && !super::through_link(folder, Path::new(&file.path)))
    {
        let full = folder.join(&file.path);
        if super::grows(&file.path) {
            // Never through a link, which would compare what is outside
            // the folder.
            let file_here = fs::symlink_metadata(&full).is_ok_and(|meta| meta.is_file());
            let start =
                file_here.then(|| super::hash_of(&full, super::compared(&file.path, file.len)));
            if start.and_then(Result::ok).flatten() == Some(file.hash) {
                seed.sent.insert(file.path.clone(), Holds::Len(file.len));
            } else {
                seed.fresh.insert(PathBuf::from(&file.path));
            }
        } else if let Ok(Some(held)) = super::held(&full)
            && held.kind != Kind::Link
            && held.hash == file.hash
        {
            seed.sent.insert(file.path.clone(), Holds::Whole(held));
            continue;
        }
        seed.touched.insert(PathBuf::from(&file.path));
    }
    seed
}

/// Whether `path`, as a laptop named it, is a plain path below a tree or a
/// folder, with no `..` that could lead out.
fn plain(path: &str) -> bool {
    !path.is_empty()
        && Path::new(path)
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
}

fn roots(roots: &[PathBuf]) -> String {
    roots
        .iter()
        .map(|root| root.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// How many commits `to` has that `from` does not, 0 when it cannot tell.
fn behind(dir: &Path, from: &str, to: &str) -> u64 {
    run(git_in(dir).args(["rev-list", "--count", &format!("{from}..{to}")]))
        .ok()
        .and_then(|count| count.trim().parse().ok())
        .unwrap_or(0)
}

/// Why an update did not reach a laptop.
enum Sent {
    /// It left.
    Closed,
    Failed(String),
}

impl From<anyhow::Error> for Sent {
    fn from(err: anyhow::Error) -> Sent {
        Sent::Failed(format!("{err:#}"))
    }
}

/// The tree's folder a batch goes to, with the tree and its repository.
struct Unit<'a> {
    source: &'a str,
    tree: &'a str,
    folder: &'a str,
}

/// A batch of a folder's changes on its way to a laptop.
#[derive(Default)]
struct FolderBatch {
    changes: Vec<Change>,
    /// What the laptop holds of each path once it takes the batch, `None`
    /// once it is removed.
    sent: Vec<(String, Option<Holds>)>,
    /// The compressed bytes so far.
    size: usize,
}

/// The bytes a change carries.
fn compressed(change: &Change) -> usize {
    match change {
        Change::File { data, .. } | Change::Append { data, .. } => data.0.len(),
        Change::Link { target, .. } => target.len(),
        Change::Removed { .. } => 0,
    }
}

/// A batch of files on its way to a laptop.
#[derive(Default)]
struct Batch {
    changes: Vec<Change>,
    /// What the laptop holds of each path once it takes the batch, `None`
    /// once it is removed.
    sent: Vec<(String, Option<Held>)>,
    /// The compressed bytes so far.
    size: usize,
}

/// Sends `request` to the laptop on `link`, failing with its reason.
fn ask(link: &Link, request: Request) -> Result<Ack, Sent> {
    match link.request(request) {
        Err(Failed::Closed) => Err(Sent::Closed),
        result => match answer(result, "the laptop") {
            Ack {
                error: Some(reason),
                ..
            } => Err(Sent::Failed(reason)),
            ack => Ok(ack),
        },
    }
}

/// Sends `source` to `peer`, with a bundle of what it lacks beyond
/// `haves`, and returns its trees as the laptop then has them.
fn send(peer: &Peer, source: &Source, haves: &[String]) -> Result<Vec<TreeStatus>, Sent> {
    let request = |request: Request| ask(&peer.link, request);
    let tips = source.tips();
    let mut len = 0;
    if !tips.iter().all(|tip| haves.contains(tip)) {
        let haves = super::present(&source.dir, haves)?;
        if let Some(bundle) = bundle(source, &haves)? {
            let mut file = fs::File::open(&bundle.0).map_err(anyhow::Error::from)?;
            loop {
                let mut data = Vec::new();
                (&mut file)
                    .take(PIECE)
                    .read_to_end(&mut data)
                    .map_err(anyhow::Error::from)?;
                if data.is_empty() {
                    break;
                }
                let size = data.len() as u64;
                let _slot = peer.slots.take();
                request(Request::MirrorPiece {
                    repo: source.repo.source.clone(),
                    offset: len,
                    data: Blob(data),
                })?;
                len += size;
            }
        }
    }
    let ack = request(Request::Mirror {
        repo: source.repo.clone(),
        bundle: len,
    })?;
    Ok(ack.trees)
}

/// A bundle file, removed when dropped.
struct Bundle(PathBuf);

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// A bundle of what `source` has beyond `haves`, `None` when that is
/// nothing.
fn bundle(source: &Source, haves: &[String]) -> Result<Option<Bundle>> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    if source.refs.is_empty() {
        return Ok(None);
    }
    let excluded: Vec<String> = haves.iter().map(|oid| format!("^{oid}")).collect();
    let count = run(git_in(&source.dir)
        .args(["rev-list", "--count"])
        .args(&source.refs)
        .args(&excluded))?;
    if count.trim() == "0" {
        return Ok(None);
    }
    let dir = config::cache_dir()?.join("mirror");
    fs::create_dir_all(&dir).with_context(|| format!("could not create {}", dir.display()))?;
    let path = dir.join(format!(
        "{}-{}.bundle",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let bundle = Bundle(path);
    let mut create = git_in(&source.dir);
    create
        .args(["bundle", "create", "--quiet"])
        .arg(&bundle.0)
        .args(&source.refs)
        .args(&excluded);
    run(&mut create)?;
    Ok(Some(bundle))
}
