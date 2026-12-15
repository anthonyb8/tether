//! The server's side of the mirror, inside the hub: which laptops have it
//! on, what each holds of each repository, and sending each what it lacks.
//!
//! A repository goes to a laptop whole each time it changes: its branches,
//! remotes and trees, with a bundle of the commits the laptop lacks, named
//! by the tips the laptop holds. Each laptop has at most one of each
//! repository's updates in flight, so they apply in order there, and a
//! change made while one crosses goes in the next.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::thread;

use anyhow::{Context, Result};

use super::{git_in, run, run_with};
use crate::config;
use crate::hub::answer;
use crate::link::{Failed, Link};
use crate::protocol::{Ack, Blob, Have, Repo, Request, TreeState, TreeStatus};

/// The most of a bundle one request carries: far under the link's
/// largest message, and a few seconds at a slow link's speed.
const PIECE: u64 = 16 * 1024 * 1024;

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
    /// Every repository with a tree under the roots, as last read, by its
    /// source.
    repos: Mutex<BTreeMap<String, Arc<Source>>>,
    peers: Mutex<Vec<Arc<Peer>>>,
    /// Started when the first laptop with the mirror on joins.
    watching: Once,
}

/// A connected laptop the hub asked about the mirror.
struct Peer {
    name: String,
    link: Arc<Link>,
    /// Why nothing is sent to it, `None` while the mirror is on.
    off: Option<String>,
    repos: Mutex<HashMap<String, Sync>>,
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
            repos: Mutex::default(),
            peers: Mutex::default(),
            watching: Once::new(),
        })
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
        });
        self.peers.lock().unwrap().push(Arc::clone(&peer));
        if !on {
            return;
        }
        let server = Arc::clone(self);
        self.watching
            .call_once(|| drop(thread::spawn(move || super::watch::run(&server))));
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
        let peers: Vec<Arc<Peer>> = self.peers.lock().unwrap().clone();
        for peer in peers.iter().filter(|peer| peer.off.is_none()) {
            self.kick(peer, &key);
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

    fn work(&self, peer: &Peer, key: &str) {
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
                    sync.sent = Some(source);
                    sync.trees = trees;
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
                ack.trees.push(TreeStatus::of(tree, state));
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

/// Sends `source` to the laptop on `link`, with a bundle of what it lacks
/// beyond `haves`, and returns its trees as the laptop then has them.
fn send(link: &Link, source: &Source, haves: &[String]) -> Result<Vec<TreeStatus>, Sent> {
    let request = |request: Request| -> Result<Ack, Sent> {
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
    };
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
