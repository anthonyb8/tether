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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Once, OnceLock};
use std::thread;
use std::time::Instant;

use anyhow::{Context, Result};

use super::files::{self, Held, Loaded, Watcher};
use super::{git_in, run, run_with};
use crate::bench::Charge;
use crate::config;
use crate::hub::answer;
use crate::link::{Failed, Link};
use crate::protocol::{Ack, Blob, Change, Hash, Have, Repo, Request, TreeState, TreeStatus};

/// The most of a bundle one request carries: far under the link's
/// largest message, and a few seconds at a slow link's speed.
const PIECE: u64 = 16 * 1024 * 1024;
/// The most compressed bytes a batch of files gathers before it is sent;
/// one file up to [`files::MAX_FILE`] goes alone, still far under the
/// link's largest message.
const BATCH: usize = 16 * 1024 * 1024;
/// A file larger than this is read once the files before it are sent, as
/// reading and compressing it takes a while.
const LARGE: u64 = 1024 * 1024;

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
    /// Signalled with each batch of files a laptop takes, for a probe.
    taken: (Mutex<()>, Condvar),
}

/// A connected laptop the hub asked about the mirror.
struct Peer {
    name: String,
    link: Arc<Link>,
    /// Why nothing is sent to it, `None` while the mirror is on.
    off: Option<String>,
    repos: Mutex<HashMap<String, Sync>>,
    /// Each tree's files, by its path.
    files: Mutex<HashMap<String, Files>>,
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
    pub fn new(roots: Vec<PathBuf>) -> Result<Server> {
        let home = std::env::var("HOME").context("HOME is not set")?;
        Ok(Server {
            home,
            roots,
            probe: super::probe_root().ok(),
            repos: Mutex::default(),
            peers: Mutex::default(),
            watching: Once::new(),
            files: OnceLock::new(),
            taken: Default::default(),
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
        let peer = Arc::new(Peer {
            name,
            link,
            off,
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
            let server = Arc::clone(self);
            thread::spawn(move || super::watch::run(&server));
        });
        let sources: Vec<String> = self.repos.lock().unwrap().keys().cloned().collect();
        for source in sources {
            self.kick(&peer, &source);
        }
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
        if let Some(watcher) = self.files.get() {
            let trees: BTreeSet<PathBuf> = self
                .repos
                .lock()
                .unwrap()
                .values()
                .flat_map(|source| {
                    source
                        .repo
                        .trees
                        .iter()
                        .map(|tree| PathBuf::from(&tree.path))
                })
                .collect();
            watcher.trees(&trees);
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

    /// Sends what a burst of saves in `tree` touched, by paths in it, to
    /// every laptop with the mirror on.
    pub fn saved(self: &Arc<Self>, tree: &Path, touched: BTreeSet<PathBuf>) {
        let Some(key) = tree.to_str() else {
            return;
        };
        for peer in self.on() {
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
    /// watches were made afresh, until a catch-up.
    pub fn stale(&self, tree: &Path) {
        let Some(key) = tree.to_str() else {
            return;
        };
        for peer in self.on() {
            peer.files
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default()
                .stale = true;
        }
    }

    /// The repository whose tree `tree` is, when `peer` has its copy of the
    /// tree in place, which files are written into.
    fn placed(&self, peer: &Peer, tree: &str) -> Option<Arc<Source>> {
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

    /// Sends `tree`'s pending files to `peer` on a thread of its own,
    /// unless a batch of them is crossing already, or its copy of the tree
    /// is not in place yet, in which case they wait for it.
    fn kick_files(self: &Arc<Self>, peer: &Arc<Peer>, tree: &str) {
        if self.placed(peer, tree).is_none() {
            return;
        }
        let mut files = peer.files.lock().unwrap();
        let Some(state) = files.get_mut(tree) else {
            return;
        };
        if state.busy || state.pending.is_empty() {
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
            let (source, touched) = {
                let mut files = peer.files.lock().unwrap();
                let state = files.entry(tree.to_owned()).or_default();
                match source {
                    Some(source) if !state.pending.is_empty() => {
                        (source, std::mem::take(&mut state.pending))
                    }
                    _ => {
                        state.busy = false;
                        return;
                    }
                }
            };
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
                    if let Some(state) = peer.files.lock().unwrap().get_mut(tree) {
                        state.stale = true;
                    }
                }
            }
        }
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
            let size = path.len()
                + match &change {
                    Change::File { data, .. } => data.0.len(),
                    Change::Link { target, .. } => target.len(),
                    Change::Removed { .. } => 0,
                };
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
        ask(
            &peer.link,
            Request::MirrorFiles {
                repo: source.repo.source.clone(),
                tree: tree.to_owned(),
                changes: batch.changes,
            },
        )?;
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
    /// already crossing, once it has.
    fn kick(self: &Arc<Self>, peer: &Arc<Peer>, key: &str) {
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
            let result = send(&peer.link, &source, &haves);
            let mut repos = peer.repos.lock().unwrap();
            let sync = repos.entry(key.to_owned()).or_default();
            match result {
                Ok(trees) => {
                    sync.haves = source.tips();
                    sync.sent = Some(Arc::clone(&source));
                    sync.trees = trees;
                    drop(repos);
                    // Files saved before a tree was in place there go now.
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
        let files: HashMap<String, (bool, Vec<String>)> = peer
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

/// Sends `source` to the laptop on `link`, with a bundle of what it lacks
/// beyond `haves`, and returns its trees as the laptop then has them.
fn send(link: &Link, source: &Source, haves: &[String]) -> Result<Vec<TreeStatus>, Sent> {
    let request = |request: Request| ask(link, request);
    let tips = source.tips();
    let mut len = 0;
    if !tips.iter().all(|tip| haves.contains(tip)) {
        let haves = present(&source.dir, haves)?;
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
