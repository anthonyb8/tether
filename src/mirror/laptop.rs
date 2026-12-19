//! The laptop's side of the mirror, inside `tether connect`: a repository
//! of tether's own for each of the server's, in tether's state directory,
//! and each tree a worktree of it at the server's path.
//!
//! A tree's `.git` naming a worktree of one of those repositories is what
//! marks it as made by tether: anything else at a tree's path is the
//! user's, and is left alone and named in `tether mirror status`.
//!
//! When a tree's HEAD moves on the server, only its HEAD and index move
//! here, never its files; a new tree is checked out once as it is added.
//! The server's working files come apart, each saved file written whole
//! into the tree and each removed one removed, only ever inside a tree
//! tether made, and never while this laptop is in charge.
//!
//! So do each tree's folders outside it, such as its Claude transcripts,
//! into a folder named after a tree tether made here, inside this home: a
//! file that only grows takes the bytes added to it only at the length
//! they were sent for, and says its length when that is not its own.
//!
//! For a catch-up, it lists what each tree tether made holds outside HEAD
//! and in its folders, read from this disk each time, and keeps only when
//! each tree last caught up, for `tether mirror status`, and which trees
//! have a catch-up under way, for `tether takeover`.
//!
//! Once this laptop has taken a tree over ([`super::takeover`]), nothing of
//! the server's is written to it, nor to its repository, and the hub is
//! told so each time the laptop joins.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, BufRead, BufReader, ErrorKind, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::handback;
use super::takeover::{self, Takeover};
use super::{Settings, branches, git, git_in, refs, remotes, run, run_with, socket_path};
use crate::config;
use crate::link::Link;
use crate::protocol::{
    Ack, Change, Handback, Have, Holding, Keep, Kept, Length, Manifest, Outside, Remote, Repo,
    Request, Tree, TreeState, TreeStatus, Writing,
};

/// What a laptop with the mirror off says, and how to turn it on.
pub(super) const OFF: &str = "enabled is not set in ~/.config/tether/mirror.toml on this laptop";

/// The mirror as the last join left it.
enum Joined {
    /// No hub has asked for the mirror since `tether connect` started.
    NotYet,
    On,
    /// Off, and why.
    Off(String),
}

const OFF_HERE: &str = "the mirror is off on this laptop";
const IN_CHARGE: &str = "this laptop is in charge, so the server's files are not written here";

/// The most a tree's list of what it holds may come to, by its paths and
/// hashes, well under the link's largest message.
const LIST: usize = crate::link::MAX_MESSAGE / 2;

pub struct Mirror {
    joined: Mutex<Joined>,
    /// Each repository's trees as last applied, by its source.
    trees: Mutex<BTreeMap<String, Vec<TreeStatus>>>,
    /// One per repository, so its pieces and its copy apply one at a
    /// time, though each request the hub sends is served on a thread of
    /// its own.
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// To the server, while connected.
    link: Mutex<Option<Arc<Link>>>,
    /// Held while the times each tree last caught up, and the trees with a
    /// catch-up under way, are read and written.
    times: Mutex<()>,
    /// Held while a handback is under way, so two never run at once.
    handing_back: Mutex<()>,
}

impl Mirror {
    /// The mirror for the life of `tether connect`, answering `tether
    /// mirror status` on its socket.
    pub fn start() -> Arc<Mirror> {
        let mirror = Arc::new(Mirror {
            joined: Mutex::new(Joined::NotYet),
            trees: Mutex::default(),
            locks: Mutex::default(),
            link: Mutex::default(),
            times: Mutex::default(),
            handing_back: Mutex::default(),
        });
        match listen() {
            Ok(Some(listener)) => {
                let serving = Arc::clone(&mirror);
                thread::spawn(move || {
                    for stream in listener.incoming().flatten() {
                        let mirror = Arc::clone(&serving);
                        thread::spawn(move || mirror.answer(stream));
                    }
                });
            }
            Ok(None) => {}
            Err(err) => eprintln!("tether: tether mirror status will not answer: {err:#}"),
        }
        mirror
    }

    pub fn connected(&self, link: Option<Arc<Link>>) {
        *self.link.lock().unwrap() = link;
    }

    /// Answers the hub's hello as the laptop joins: what the copies here
    /// hold when the mirror is on, nothing when it is off, and an error
    /// when the homes differ, since every path is mirrored as it is.
    pub fn hello(&self, home: &str) -> Ack {
        let (joined, ack) = match hello(home).and_then(|held| self.joining(held)) {
            Ok(Some(Copies {
                have,
                writing,
                trees: _,
            })) => (
                Joined::On,
                Ack {
                    holding: Some(have),
                    writing,
                    ..Ack::ok()
                },
            ),
            Ok(None) => (Joined::Off(OFF.into()), Ack::ok()),
            Err(err) => {
                let reason = format!("{err:#}");
                (Joined::Off(reason.clone()), Ack::error(reason))
            }
        };
        *self.joined.lock().unwrap() = joined;
        ack
    }

    /// Marks each tree `copies` names, none taken over, as catching up
    /// until the hub says it has, since a laptop that joins is caught up on
    /// each.
    fn joining(&self, copies: Option<Copies>) -> Result<Option<Copies>> {
        let Some(copies) = copies else {
            return Ok(None);
        };
        let _held = self.times.lock().unwrap();
        let mut catching_up = catching_up()?;
        catching_up.extend(copies.trees.iter().cloned());
        write_json(&catching_up_path()?, &catching_up)?;
        Ok(Some(copies))
    }

    /// Adds `tree` to the trees with a catch-up under way, or takes it out.
    fn catching_up(&self, tree: &str, under_way: bool) -> Result<()> {
        let _held = self.times.lock().unwrap();
        let mut trees = catching_up()?;
        if under_way {
            trees.insert(tree.to_owned());
        } else {
            trees.remove(tree);
        }
        // Only trees still here, so the record never grows without end.
        trees.retain(|path| Path::new(path).is_dir());
        write_json(&catching_up_path()?, &trees)
    }

    /// Writes a piece of `source`'s bundle into its spool.
    pub fn piece(&self, source: &str, offset: u64, data: &[u8]) -> Ack {
        // Checked here as well as in apply, so a server cannot fill this
        // disk with pieces while the mirror is off.
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let _turn = match turn(|taken| taken.has_repo(source)) {
            Ok(turn) => turn,
            Err(refused) => return Ack::error(refused),
        };
        let lock = self.lock(source);
        let _held = lock.lock().unwrap();
        match spool(source, offset, data) {
            Ok(()) => Ack::ok(),
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    fn on(&self) -> bool {
        matches!(*self.joined.lock().unwrap(), Joined::On)
    }

    /// Makes the copy of `repo` match the server's, unbundling `bundle`
    /// spooled bytes first.
    pub fn apply(&self, repo: &Repo, bundle: u64) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let (_turn, taken) = match take_turn(false).and_then(|turn| Ok((turn, takeover::load()?))) {
            Ok(held) => held,
            Err(err) => return Ack::error(format!("{err:#}")),
        };
        // Its branches move with the server's, which would move a tree's
        // taken over here under it.
        if taken.has_repo(&repo.source) {
            return Ack::error(IN_CHARGE);
        }
        let lock = self.lock(&repo.source);
        let _held = lock.lock().unwrap();
        match apply(repo, bundle, &taken) {
            Ok(trees) => {
                self.trees
                    .lock()
                    .unwrap()
                    .insert(repo.source.clone(), trees.clone());
                Ack { trees, ..Ack::ok() }
            }
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// Writes a batch of the server's saved files into its copy of `tree`,
    /// a worktree of the copy of `source`.
    pub fn files(&self, source: &str, tree: &str, changes: &[Change]) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let _turn = match turn(|taken| taken.has_tree(tree) || taken.has_repo(source)) {
            Ok(turn) => turn,
            Err(refused) => return Ack::error(refused),
        };
        // Held as an update is, so a tree is never written while it is
        // being added or removed.
        let lock = self.lock(source);
        let _held = lock.lock().unwrap();
        match write_files(source, tree, changes) {
            Ok(()) => Ack::ok(),
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// Writes a batch of the server's changes in `folder`, a folder of the
    /// tree at `tree` outside it, when that tree is one tether made here
    /// from the copy of `source`.
    pub fn folder(&self, source: &str, tree: &str, folder: &str, changes: &[Change]) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let _turn = match turn(|taken| taken.has_tree(tree) || taken.has_repo(source)) {
            Ok(turn) => turn,
            Err(refused) => return Ack::error(refused),
        };
        // Held as the tree's repository is, so the tree is never removed
        // while its folder is written on the strength of it.
        let lock = self.lock(source);
        let _held = lock.lock().unwrap();
        match write_folder(source, tree, folder, changes) {
            Ok(lengths) => Ack {
                lengths,
                ..Ack::ok()
            },
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// Lists what this laptop's copy of `tree`, a worktree of the copy of
    /// `source`, holds that git on the server cannot tell.
    pub fn manifest(&self, source: &str, tree: &str) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        // Nothing is sent to a laptop in charge, so nothing is listed.
        let _turn = match turn(|taken| taken.has_tree(tree) || taken.has_repo(source)) {
            Ok(turn) => turn,
            Err(refused) => return Ack::error(refused),
        };
        // Under way from here until the hub says it is done, so a catch-up
        // cut off shows in `tether takeover`.
        if ours(source, tree).is_ok()
            && let Err(err) = self.catching_up(tree, true)
        {
            return Ack::error(format!("{err:#}"));
        }
        let lock = self.lock(source);
        let _held = lock.lock().unwrap();
        match manifest(source, tree) {
            Ok(manifest) => Ack {
                manifest: Some(Box::new(manifest)),
                ..Ack::ok()
            },
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// Records that this laptop's copy of `tree` caught up just now.
    pub fn caught_up(&self, source: &str, tree: &str) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let result = ours(source, tree).and_then(|()| {
            {
                let _held = self.times.lock().unwrap();
                let mut times = times()?;
                times.insert(tree.to_owned(), crate::state::now());
                // Only trees still here, so the record never grows without end.
                times.retain(|path, _| Path::new(path).is_dir());
                write_json(&times_path()?, &times)?;
            }
            self.catching_up(tree, false)
        });
        match result {
            Ok(()) => Ack::ok(),
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// Removes the copy of `source`, which the server no longer has a tree
    /// of, and each of its trees here, unless this laptop is in charge.
    pub fn gone(&self, source: &str) -> Ack {
        if !self.on() {
            return Ack::error(OFF_HERE);
        }
        let _turn = match turn(|taken| taken.has_repo(source)) {
            Ok(turn) => turn,
            Err(refused) => return Ack::error(refused),
        };
        let lock = self.lock(source);
        let _held = lock.lock().unwrap();
        match gone(source) {
            Ok(()) => {
                self.trees.lock().unwrap().remove(source);
                Ack::ok()
            }
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    fn lock(&self, source: &str) -> Arc<Mutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        Arc::clone(locks.entry(source.to_owned()).or_default())
    }

    /// Answers one `tether mirror status`.
    fn answer(&self, stream: UnixStream) {
        let Ok(mut writer) = stream.try_clone() else {
            return;
        };
        let mut line = String::new();
        if BufReader::new(stream).read_line(&mut line).is_err() {
            return;
        }
        let ack = match serde_json::from_str::<Request>(&line) {
            Ok(Request::MirrorStatus) => self.report(),
            Ok(Request::MirrorWriting { .. }) => self.tell_hub(),
            Ok(Request::MirrorHandback { keep }) => self.handback(keep),
            Ok(_) => {
                Ack::error("tether connect answers only mirror status, takeover and handback here")
            }
            Err(err) => Ack::error(format!("bad request: {err}")),
        };
        let _ = writeln!(writer, "{}", serde_json::to_string(&ack).unwrap());
    }

    /// Tells the hub, while linked, every tree taken over here, as `tether
    /// takeover` asks once it has taken more over. The list is read from
    /// this disk, not from the request, so it is always the whole record.
    fn tell_hub(&self) -> Ack {
        let writing = match takeover::load() {
            Ok(taken) => taken.writing(),
            Err(err) => return Ack::error(format!("{err:#}")),
        };
        let Some(link) = self.link.lock().unwrap().clone() else {
            return Ack::error(takeover::NOT_LINKED);
        };
        match link.request(Request::MirrorWriting { writing }) {
            Ok(ack) => ack,
            Err(_) => Ack::error("the server did not answer"),
        }
    }

    /// Hands every tree taken over here back to the server, over the link,
    /// for `tether handback`; never two at once, and never without a link.
    fn handback(&self, keep: Option<Keep>) -> Ack {
        let Ok(_one) = self.handing_back.try_lock() else {
            return Ack::error("a handback is already under way on this laptop");
        };
        let Some(link) = self.link.lock().unwrap().clone() else {
            return Ack::error(handback::NOT_LINKED);
        };
        match handback::hand_back(&link, keep) {
            Ok(handed) => Ack {
                handback: Some(Box::new(Handback {
                    compared: None,
                    handed,
                })),
                ..Ack::ok()
            },
            Err(err) => Ack::error(format!("{err:#}")),
        }
    }

    /// The hub's view while connected, which knows how far behind each
    /// tree is, else each tree as last applied here; with when each last
    /// caught up, and which this laptop took over, which only it keeps.
    fn report(&self) -> Ack {
        let mut ack = self.trees_now();
        let times = {
            let _held = self.times.lock().unwrap();
            times().unwrap_or_default()
        };
        let taken = takeover::load().unwrap_or_default();
        for tree in &mut ack.trees {
            tree.caught_up = times.get(&tree.path).copied();
            if taken.has_tree(&tree.path) {
                tree.state = TreeState::TakenOver;
            }
        }
        ack
    }

    /// Each tree, as the hub sees it while connected, else as last applied
    /// here.
    fn trees_now(&self) -> Ack {
        let link = self.link.lock().unwrap().clone();
        if let Some(ack) = link.and_then(|link| link.request(Request::MirrorStatus).ok()) {
            return ack;
        }
        match &*self.joined.lock().unwrap() {
            Joined::Off(reason) => Ack::error(reason.clone()),
            Joined::NotYet => match Settings::load() {
                Ok(settings) if !settings.enabled => Ack::error(OFF),
                Ok(_) => {
                    Ack::error("the server has not started the mirror since tether connect did")
                }
                Err(err) => Ack::error(format!("{err:#}")),
            },
            Joined::On => Ack {
                trees: self
                    .trees
                    .lock()
                    .unwrap()
                    .values()
                    .flatten()
                    .cloned()
                    .collect(),
                ..Ack::ok()
            },
        }
    }
}

/// Binds the socket `tether mirror status` asks on, or `None` when
/// another `tether connect` holds it.
fn listen() -> Result<Option<UnixListener>> {
    let path = socket_path()?;
    if UnixStream::connect(&path).is_ok() {
        return Ok(None);
    }
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("could not create {}", dir.display()))?;
    }
    // Left by a connect that did not exit cleanly.
    let _ = fs::remove_file(&path);
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("could not listen on {}", path.display()))?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    Ok(Some(listener))
}

/// What the copies here hold, for the hub's hello.
struct Copies {
    have: Vec<Have>,
    /// Each tree taken over here.
    writing: Vec<Writing>,
    /// Each other tree tether made here, by its path.
    trees: Vec<String>,
}

/// What the copies here hold, `None` when the mirror is off here.
fn hello(home: &str) -> Result<Option<Copies>> {
    if !Settings::load()?.enabled {
        return Ok(None);
    }
    let mine = std::env::var("HOME").context("HOME is not set on this laptop")?;
    if mine != home {
        bail!(
            "the server's home is {home} and this laptop's is {mine}; the mirror needs them the same, since each tree goes to the same path"
        );
    }
    let taken = takeover::load()?;
    let writing = taken.writing();
    let repos = repos_dir()?;
    let entries = match fs::read_dir(&repos) {
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok(Some(Copies {
                have: Vec::new(),
                writing,
                trees: Vec::new(),
            }));
        }
        result => result.with_context(|| format!("could not read {}", repos.display()))?,
    };
    let mut have = Vec::new();
    let mut trees = Vec::new();
    for entry in entries.flatten() {
        let dir = entry.path();
        // A copy that cannot be read is left out, so the server sends it whole.
        let (Ok(source), Ok(oids)) = (
            run(git_in(&dir).args(["config", "tether.source"])),
            tips(&dir),
        ) else {
            continue;
        };
        have.push(Have {
            source: source.trim_end().to_owned(),
            oids,
        });
        trees.extend(
            worktrees(&dir)
                .into_iter()
                .flatten()
                .filter_map(|tree| tree.path.to_str().map(str::to_owned))
                .filter(|tree| !taken.has_tree(tree)),
        );
    }
    Ok(Some(Copies {
        have,
        writing,
        trees,
    }))
}

/// The mirror's data: the repositories, and the bundles on their way.
pub(super) fn data_dir() -> Result<PathBuf> {
    Ok(config::state_dir()?.join("mirror"))
}

pub(super) fn repos_dir() -> Result<PathBuf> {
    Ok(data_dir()?.join("repos"))
}

/// The name of the copy of `source` and of its spool: a hash of the
/// server's path, which may hold anything a file name cannot.
fn id(source: &str) -> String {
    crate::protocol::hex(&blake3::hash(source.as_bytes()).as_bytes()[..8])
}

pub(super) fn repo_dir(source: &str) -> Result<PathBuf> {
    Ok(repos_dir()?.join(format!("{}.git", id(source))))
}

pub(super) fn spool_path(source: &str) -> Result<PathBuf> {
    Ok(data_dir()?
        .join("spool")
        .join(format!("{}.bundle", id(source))))
}

/// Takes this process's turn on the lock `tether takeover` and the
/// mirror's writes share across processes: shared for a write, so writes go
/// on side by side, and exclusive for a takeover, so a write already under
/// way finishes before the takeover records how the trees stand, and none
/// starts until it has written what it took over. Held until dropped.
pub(super) fn take_turn(exclusive: bool) -> Result<fs::File> {
    let path = data_dir()?.join("takeover.lock");
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("could not create {}", dir.display()))?;
    }
    let file = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("could not open {}", path.display()))?;
    if exclusive {
        file.lock()
    } else {
        file.lock_shared()
    }
    .with_context(|| format!("could not lock {}", path.display()))?;
    Ok(file)
}

/// A write's turn, once the trees taken over here, read under it, show the
/// write may go ahead; else why it is refused, as this laptop is in charge
/// of what `taken` picks out, or cannot tell whether it is.
fn turn(taken: impl FnOnce(&Takeover) -> bool) -> Result<fs::File, String> {
    let turn = take_turn(false).map_err(|err| format!("{err:#}"))?;
    match takeover::load() {
        Ok(record) if taken(&record) => Err(IN_CHARGE.into()),
        Ok(_) => Ok(turn),
        Err(err) => Err(format!("{err:#}")),
    }
}

fn spool(source: &str, offset: u64, data: &[u8]) -> Result<()> {
    write_piece(&spool_path(source)?, offset, data)
}

/// Writes a piece of a bundle at `offset` into the spool at `path`; the
/// first starts it afresh. The hub spools a laptop's handback with it too.
pub(super) fn write_piece(path: &Path, offset: u64, data: &[u8]) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("could not create {}", dir.display()))?;
    }
    let mut file = if offset == 0 {
        fs::File::create(path)
    } else {
        fs::File::options().append(true).open(path)
    }
    .with_context(|| format!("could not open {}", path.display()))?;
    let len = file.metadata()?.len();
    if len != offset {
        bail!("a piece of the bundle arrived at {offset} bytes, with {len} spooled");
    }
    file.write_all(data)
        .with_context(|| format!("could not write {}", path.display()))
}

/// The commits the copy at `dir` has, by its branches and its trees' HEADs.
fn tips(dir: &Path) -> Result<Vec<String>> {
    let mut oids: BTreeSet<String> = branches(dir)?.into_iter().map(|b| b.oid).collect();
    oids.extend(worktrees(dir)?.into_iter().map(|tree| tree.oid));
    oids.extend(refs(dir, "refs/remotes")?.into_iter().map(|r| r.oid));
    Ok(oids.into_iter().collect())
}

/// A worktree of a copy, as `git worktree list` gives it.
pub(super) struct Worktree {
    pub path: PathBuf,
    pub oid: String,
    pub branch: Option<String>,
    /// Whether it is locked, which keeps git from adding a tree in place of
    /// it once its folder is gone.
    pub locked: bool,
}

pub(super) fn worktrees(dir: &Path) -> Result<Vec<Worktree>> {
    let mut cmd = git_in(dir);
    cmd.args(["worktree", "list", "--porcelain", "-z"]);
    let out = cmd.output().context("could not run git")?;
    super::check(&cmd, &out)?;
    let mut trees = Vec::new();
    // Records end with an empty field; the bare repository's own is skipped.
    for record in out
        .stdout
        .split(|&b| b == 0)
        .collect::<Vec<_>>()
        .split(|field| field.is_empty())
    {
        let mut tree = Worktree {
            path: PathBuf::new(),
            oid: String::new(),
            branch: None,
            locked: false,
        };
        let mut bare = false;
        for &raw in record {
            // A path is kept as its bytes, so one that is not UTF-8 is seen
            // as it is rather than as another path.
            if let Some(path) = raw.strip_prefix(b"worktree ") {
                tree.path = PathBuf::from(std::ffi::OsStr::from_bytes(path));
                continue;
            }
            let field = String::from_utf8_lossy(raw);
            if let Some(oid) = field.strip_prefix("HEAD ") {
                oid.clone_into(&mut tree.oid);
            } else if let Some(branch) = field.strip_prefix("branch refs/heads/") {
                tree.branch = Some(branch.to_owned());
            } else if field == "bare" {
                bare = true;
            } else if field == "locked" || field.starts_with("locked ") {
                tree.locked = true;
            }
        }
        if !bare && !tree.path.as_os_str().is_empty() {
            trees.push(tree);
        }
    }
    Ok(trees)
}

/// Makes the copy of `repo` match it, and says how each tree stands.
fn apply(repo: &Repo, bundle: u64, taken: &Takeover) -> Result<Vec<TreeStatus>> {
    let dir = repo_dir(&repo.source)?;
    if !dir.exists() {
        fs::create_dir_all(repos_dir()?)?;
        // Made aside and moved into place, so a copy that is there is whole.
        let new = dir.with_extension("new");
        let _ = fs::remove_dir_all(&new);
        let mut init = git();
        init.args(["init", "--quiet", "--bare"]).arg(&new);
        run(&mut init)?;
        run(git_in(&new).args(["config", "tether.source", &repo.source]))?;
        fs::rename(&new, &dir)?;
    }
    if bundle > 0 {
        let spool = spool_path(&repo.source)?;
        let len = fs::metadata(&spool).map(|meta| meta.len()).unwrap_or(0);
        if len != bundle {
            bail!("the bundle has {len} of its {bundle} bytes here");
        }
        // Objects only, written no refs, as a fetch would refuse to move a
        // branch a worktree has checked out; the refs are set below.
        run(git_in(&dir).args(["bundle", "unbundle"]).arg(&spool))?;
        let _ = fs::remove_file(&spool);
    }
    // As they were before the branches move, so a tree whose branch moved
    // is seen to have moved.
    let before = worktrees(&dir)?;
    set_branches(&dir, repo)?;
    set_remotes(&dir, &repo.remotes)?;

    let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
    let trees = repo
        .trees
        .iter()
        .map(|tree| {
            let state = match place(&dir, tree, &before, &home, taken) {
                Ok(()) => TreeState::InStep,
                Err(Placed::Refused(reason)) => TreeState::Refused(reason),
                Err(Placed::Failed(err)) => TreeState::Failed(format!("{err:#}")),
            };
            TreeStatus::of(tree, state)
        })
        .collect();
    // A tree gone from the server goes here too; every worktree of the
    // copy is one tether made, and none is taken over, as its repository
    // would be refused.
    for gone in before
        .iter()
        .filter(|tree| !repo.trees.iter().any(|t| Path::new(&t.path) == tree.path))
    {
        let mut remove = git_in(&dir);
        remove
            .args(["worktree", "remove", "--force"])
            .arg(&gone.path);
        if let Err(err) = run(&mut remove) {
            eprintln!("tether: could not remove {}: {err:#}", gone.path.display());
        }
    }
    run(git_in(&dir).args(["worktree", "prune"]))?;
    Ok(trees)
}

/// Sets every branch, its upstream and its upstream's tracking ref, as the
/// server has them.
fn set_branches(dir: &Path, repo: &Repo) -> Result<()> {
    let here = branches(dir)?;
    let mut updates = String::new();
    for branch in &repo.branches {
        if !here
            .iter()
            .any(|b| b.name == branch.name && b.oid == branch.oid)
        {
            updates.push_str(&format!(
                "update refs/heads/{} {}\n",
                branch.name, branch.oid
            ));
        }
    }
    for gone in here
        .iter()
        .filter(|b| !repo.branches.iter().any(|branch| branch.name == b.name))
    {
        updates.push_str(&format!("delete refs/heads/{}\n", gone.name));
        let _ = run(git_in(dir).args([
            "config",
            "--remove-section",
            &format!("branch.{}", gone.name),
        ]));
    }
    let tracked = refs(dir, "refs/remotes")?;
    for wanted in repo.tracking.iter().filter(|r| !tracked.contains(r)) {
        updates.push_str(&format!("update {} {}\n", wanted.name, wanted.oid));
    }
    for gone in tracked
        .iter()
        .filter(|r| !repo.tracking.iter().any(|w| w.name == r.name))
    {
        updates.push_str(&format!("delete {}\n", gone.name));
    }
    if !updates.is_empty() {
        run_with(
            git_in(dir).args(["update-ref", "--stdin"]),
            updates.as_bytes(),
        )?;
    }
    for branch in &repo.branches {
        let had = here
            .iter()
            .find(|b| b.name == branch.name)
            .and_then(|b| b.upstream.as_ref());
        if had == branch.upstream.as_ref() {
            continue;
        }
        let section = format!("branch.{}", branch.name);
        let _ = run(git_in(dir).args(["config", "--remove-section", &section]));
        if let Some(upstream) = &branch.upstream {
            run(git_in(dir).args(["config", &format!("{section}.remote"), &upstream.remote]))?;
            run(git_in(dir).args(["config", &format!("{section}.merge"), &upstream.merge]))?;
        }
    }
    Ok(())
}

/// Sets every remote's URL and refspecs as the server has them, so a push
/// from here goes where it would from there.
fn set_remotes(dir: &Path, wanted: &[Remote]) -> Result<()> {
    let here = remotes(dir)?;
    for remote in &here {
        if !wanted.contains(remote) {
            run(git_in(dir).args([
                "config",
                "--remove-section",
                &format!("remote.{}", remote.name),
            ]))?;
        }
    }
    for remote in wanted.iter().filter(|remote| !here.contains(remote)) {
        let section = format!("remote.{}", remote.name);
        run(git_in(dir).args(["config", &format!("{section}.url"), &remote.url]))?;
        for fetch in &remote.fetch {
            run(git_in(dir).args(["config", "--add", &format!("{section}.fetch"), fetch]))?;
        }
    }
    Ok(())
}

/// Why a tree was not put in place.
enum Placed {
    /// Its path is not tether's to write.
    Refused(String),
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for Placed {
    fn from(err: anyhow::Error) -> Placed {
        Placed::Failed(err)
    }
}

/// Puts `tree` in place: adds it when its path is free, moves its HEAD
/// and index when tether made it, and refuses anything else there.
fn place(
    dir: &Path,
    tree: &Tree,
    before: &[Worktree],
    home: &Path,
    taken: &Takeover,
) -> Result<(), Placed> {
    let path = Path::new(&tree.path);
    if !in_home(path, home) {
        return Err(Placed::Refused(
            "not a plain path inside this laptop's home".into(),
        ));
    }
    // Whatever is there now, even nothing, as after the tree was removed
    // here: the path is this laptop's to fill.
    if taken.has_tree(&tree.path) {
        return Err(Placed::Refused(
            "this laptop took over the tree at this path".into(),
        ));
    }
    match made_by(path)? {
        Made::Nothing => add(dir, tree)?,
        Made::Copy(copy) if copy == dir => {
            let was = before.iter().find(|wt| wt.path == path);
            if was.is_some_and(|wt| wt.branch == tree.branch && wt.oid == tree.oid) {
                return Ok(());
            }
            let mut head = git();
            head.arg("-C").arg(path);
            match &tree.branch {
                Some(branch) => {
                    head.args(["symbolic-ref", "HEAD", &format!("refs/heads/{branch}")])
                }
                None => head.args(["update-ref", "--no-deref", "HEAD", &tree.oid]),
            };
            run(&mut head)?;
            if was.is_none_or(|wt| wt.oid != tree.oid) {
                // The index only: the server's working files come apart.
                let mut index = git();
                index
                    .arg("-C")
                    .arg(path)
                    .args(["read-tree", "--reset", "HEAD"]);
                run(&mut index)?;
            }
        }
        // A tree of another repository on the server at this path before,
        // whose copy goes first.
        Made::Copy(other) => {
            let mut remove = git_in(&other);
            remove.args(["worktree", "remove", "--force"]).arg(path);
            run(&mut remove)?;
            add(dir, tree)?;
        }
        Made::Elsewhere => {
            return Err(Placed::Refused(
                "a folder tether did not make is at this path; move it to mirror the tree".into(),
            ));
        }
    }
    Ok(())
}

/// What is at a tree's path.
pub(super) enum Made {
    /// Nothing, or an empty folder.
    Nothing,
    /// A worktree of the copy whose git directory this is.
    Copy(PathBuf),
    /// Anything else, which is the user's.
    Elsewhere,
}

pub(super) fn made_by(path: &Path) -> Result<Made> {
    let meta = match fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Made::Nothing),
        result => result.with_context(|| format!("could not look at {}", path.display()))?,
    };
    if !meta.is_dir() {
        return Ok(Made::Elsewhere);
    }
    if fs::read_dir(path)?.next().is_none() {
        return Ok(Made::Nothing);
    }
    let Ok(link) = fs::read_to_string(path.join(".git")) else {
        return Ok(Made::Elsewhere);
    };
    let Some(admin) = link.trim_end().strip_prefix("gitdir: ") else {
        return Ok(Made::Elsewhere);
    };
    // git writes it relative to the tree when worktree.useRelativePaths is set.
    let Ok(admin) = path.join(admin).canonicalize() else {
        return Ok(Made::Elsewhere);
    };
    let Ok(repos) = repos_dir()?.canonicalize() else {
        return Ok(Made::Elsewhere);
    };
    match admin
        .strip_prefix(&repos)
        .ok()
        .and_then(|rest| rest.components().next())
    {
        Some(Component::Normal(copy)) => Ok(Made::Copy(repos_dir()?.join(copy))),
        _ => Ok(Made::Elsewhere),
    }
}

/// Adds `tree` as a worktree of the copy, checking its files out once.
fn add(dir: &Path, tree: &Tree) -> Result<()> {
    let path = Path::new(&tree.path);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("could not create {}", parent.display()))?;
    }
    let mut add = git_in(dir);
    // Forced, as the branch may still be checked out in a tree whose HEAD
    // moves off it later in this same update.
    add.args(["worktree", "add", "--quiet", "--force"]);
    match &tree.branch {
        Some(branch) => add.arg(path).arg(branch),
        None => add.arg("--detach").arg(path).arg(&tree.oid),
    };
    run(&mut add)?;
    Ok(())
}

/// Whether `path` is absolute, inside `home` and not it, with no `..` or
/// `.` that could lead out.
pub(super) fn in_home(path: &Path, home: &Path) -> bool {
    let plain = path
        .components()
        .all(|part| matches!(part, Component::RootDir | Component::Normal(_)));
    path.is_absolute() && plain && path.starts_with(home) && path != home
}

/// Fails unless the tree at `tree` is one tether made here from the copy
/// of `source`, inside this home.
pub(super) fn ours(source: &str, tree: &str) -> Result<()> {
    let root = Path::new(tree);
    let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
    if !in_home(root, &home) {
        bail!("{tree} is not a plain path inside this laptop's home");
    }
    match made_by(root)? {
        Made::Copy(copy) if copy == repo_dir(source)? => Ok(()),
        _ => bail!("{tree} is not a tree tether made here"),
    }
}

/// What the tree at `tree`, one tether made from the copy of `source`,
/// holds outside its HEAD, and in each of its folders that this laptop's
/// own templates name.
fn manifest(source: &str, tree: &str) -> Result<Manifest> {
    ours(source, tree)?;
    let root = Path::new(tree);
    let mut head = git();
    head.arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "--quiet", "HEAD"]);
    let head = run(&mut head)?.trim_end().to_owned();
    // Refreshing the index here too, so the next catch-up reads only what
    // changed since.
    let files: Vec<Outside> = super::outside(root, true)?
        .into_iter()
        .map(|path| {
            let held = super::held(&root.join(&path))
                .with_context(|| format!("could not read {path} in {tree}"))?;
            Ok(Outside { path, held })
        })
        .collect::<Result<_>>()?;
    let mut folders = Vec::new();
    for template in Settings::load()?.folders {
        let folder = super::folder(&template, tree);
        if let Some(files) = kept(&folder, false)? {
            folders.push(Holding {
                folder: folder.to_string_lossy().into_owned(),
                files,
            });
        }
    }
    // A path and a hash, with room for how they are written.
    let size: usize = files.iter().map(|file| file.path.len() + 48).sum::<usize>()
        + folders
            .iter()
            .flat_map(|held| &held.files)
            .map(|file| file.path.len() + 48)
            .sum::<usize>();
    if size > LIST {
        bail!("{tree} holds too many files outside HEAD and in its folders to list");
    }
    Ok(Manifest {
        head,
        files,
        folders,
    })
}

/// Each file in `folder`, never through a link, with its length and the
/// hash a catch-up compares, or with `whole`, the hash of all of it; `None`
/// when there is no such folder.
pub(super) fn kept(folder: &Path, whole: bool) -> Result<Option<Vec<Kept>>> {
    kept_where(folder, whole, &|_, _| true)
}

/// [`kept`], of only the files `wanted` picks by their path in `folder`
/// and their metadata.
pub(super) fn kept_where(
    folder: &Path,
    whole: bool,
    wanted: &dyn Fn(&str, &fs::Metadata) -> bool,
) -> Result<Option<Vec<Kept>>> {
    let mut files = Vec::new();
    let mut dirs = vec![PathBuf::new()];
    while let Some(dir) = dirs.pop() {
        let entries = match fs::read_dir(folder.join(&dir)) {
            Err(err) if err.kind() == ErrorKind::NotFound && dir.as_os_str().is_empty() => {
                return Ok(None);
            }
            // Gone since it was listed.
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            result => result.with_context(|| format!("could not read {}", folder.display()))?,
        };
        for entry in entries.flatten() {
            let rel = dir.join(entry.file_name());
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                dirs.push(rel);
                continue;
            }
            if !kind.is_file() {
                continue;
            }
            let (Some(path), Ok(meta)) = (rel.to_str(), entry.metadata()) else {
                continue;
            };
            if !wanted(path, &meta) {
                continue;
            }
            let len = meta.len();
            let compared = if whole {
                len
            } else {
                super::compared(path, len)
            };
            // Gone or cut short since, which the hub then sends whole.
            let Some(hash) = super::hash_of(&entry.path(), compared)? else {
                continue;
            };
            files.push(Kept {
                path: path.to_owned(),
                len,
                hash,
            });
        }
    }
    Ok(Some(files))
}

/// Where the time each tree last caught up is kept, so it outlasts this
/// `tether connect`.
fn times_path() -> Result<PathBuf> {
    Ok(data_dir()?.join("caught-up.json"))
}

/// When each tree last caught up, by its path.
pub(super) fn times() -> Result<BTreeMap<String, u64>> {
    read_json(&times_path()?)
}

/// Where the trees with a catch-up under way are kept, so one cut off by
/// the link dropping outlasts this `tether connect`.
fn catching_up_path() -> Result<PathBuf> {
    Ok(data_dir()?.join("catching-up.json"))
}

/// The trees with a catch-up under way, by their paths.
pub(super) fn catching_up() -> Result<BTreeSet<String>> {
    read_json(&catching_up_path()?)
}

/// What the JSON file at `path` holds, the default when there is none.
pub(super) fn read_json<T: DeserializeOwned + Default>(path: &Path) -> Result<T> {
    match fs::read(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(T::default()),
        result => {
            let bytes = result.with_context(|| format!("could not read {}", path.display()))?;
            serde_json::from_slice(&bytes)
                .with_context(|| format!("could not read {}", path.display()))
        }
    }
}

/// Writes `value` as JSON to `path`, whole or not at all.
/// Written through to the disk before it is moved into place, and the
/// move after, so what a takeover records outlasts a power cut.
pub(super) fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let dir = path.parent().context("a record has no folder")?;
    fs::create_dir_all(dir).with_context(|| format!("could not create {}", dir.display()))?;
    replace(path, |temp| {
        let mut file = fs::File::create(temp)?;
        file.write_all(&serde_json::to_vec(value)?)?;
        file.sync_all()
    })?;
    fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .with_context(|| format!("could not write {} to the disk", path.display()))
}

/// Removes each tree of the copy of `source` that tether made, then the
/// copy, unless a tree could not be removed.
fn gone(source: &str) -> Result<()> {
    let dir = repo_dir(source)?;
    if !dir.exists() {
        return Ok(());
    }
    for tree in worktrees(&dir)? {
        // A path that is no longer tether's is left as it is.
        if !matches!(made_by(&tree.path)?, Made::Copy(copy) if copy == dir) {
            continue;
        }
        let mut remove = git_in(&dir);
        remove
            .args(["worktree", "remove", "--force"])
            .arg(&tree.path);
        run(&mut remove)?;
    }
    fs::remove_dir_all(&dir).with_context(|| format!("could not remove {}", dir.display()))?;
    let _ = fs::remove_file(spool_path(source)?);
    Ok(())
}

/// Applies `changes` to the tree at `tree`, when it is one tether made from
/// the copy of `source`, trying each and failing with the first that failed.
fn write_files(source: &str, tree: &str, changes: &[Change]) -> Result<()> {
    ours(source, tree)?;
    change_files(Path::new(tree), changes)
}

/// Applies `changes` inside the tree at `root`, never outside it nor in a
/// `.git`, trying each and failing with the first that failed. The hub
/// applies a laptop's handback with it too.
pub(super) fn change_files(root: &Path, changes: &[Change]) -> Result<()> {
    let failed: Vec<String> = changes
        .iter()
        .filter_map(|change| change_file(root, change).err())
        .map(|err| format!("{err:#}"))
        .collect();
    match failed.as_slice() {
        [] => Ok(()),
        [only] => bail!("{only}"),
        [first, rest @ ..] => bail!("{first}, and {} more failed", rest.len()),
    }
}

/// Writes `changes` into `folder`, when it is the folder one of this
/// laptop's own templates names for the tree at `tree`, and that tree is
/// one tether made here from the copy of `source`.
fn write_folder(source: &str, tree: &str, folder: &str, changes: &[Change]) -> Result<Vec<Length>> {
    let root = Path::new(folder);
    let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
    if !in_home(Path::new(tree), &home) {
        bail!("{tree} is not a plain path inside this laptop's home");
    }
    // The laptop's own templates, not the server's word, say where a tree's
    // folders are, so a server cannot make a folder anywhere in this home.
    let named = Settings::load()?
        .folders
        .iter()
        .any(|template| super::folder(template, tree) == root);
    if !in_home(root, &home) || !named {
        bail!(
            "{folder} is not one of {tree}'s folders in this laptop's ~/.config/tether/mirror.toml"
        );
    }
    match made_by(Path::new(tree))? {
        Made::Copy(copy) if copy == repo_dir(source)? => {}
        _ => bail!("{tree} is not a tree tether made here"),
    }
    change_folder(root, changes)
}

/// Writes `changes` into the folder at `root`, never outside it; the folder
/// is made only for a change that writes, and goes once its removals leave
/// it empty. Returns each append that found its file at another length,
/// and fails with the first change that failed, having tried each. The hub
/// applies a laptop's handback with it too.
pub(super) fn change_folder(root: &Path, changes: &[Change]) -> Result<Vec<Length>> {
    let folder = root.display();
    let writes = changes.iter().any(|change| match change {
        Change::File { .. } | Change::Link { .. } => true,
        Change::Append { offset, .. } => *offset == 0,
        Change::Removed { .. } => false,
    });
    if writes {
        // Private, as what is in it is: a conversation, or a run's state.
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)
            .with_context(|| format!("could not create {folder}"))?;
    }
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.is_dir() => {}
        // Nothing here to remove or append to.
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok(changes
                .iter()
                .filter_map(|change| match change {
                    Change::Append { path, .. } => Some(Length {
                        path: path.clone(),
                        len: 0,
                    }),
                    _ => None,
                })
                .collect());
        }
        _ => bail!("{folder} is not a folder here"),
    }
    let mut lengths = Vec::new();
    let mut failed = Vec::new();
    for change in changes {
        let result = match change {
            Change::Append { path, offset, data } => {
                append(root, path, *offset, &data.0).map(|len| {
                    lengths.extend(len.map(|len| Length {
                        path: path.clone(),
                        len,
                    }))
                })
            }
            change => change_file(root, change),
        };
        if let Err(err) = result {
            failed.push(format!("{err:#}"));
        }
    }
    // Emptied, as keel's run folder is once the run moves to the archive;
    // only the folder itself, never what is above it.
    if changes
        .iter()
        .any(|change| matches!(change, Change::Removed { .. }))
    {
        let _ = fs::remove_dir(root);
    }
    match failed.as_slice() {
        [] => Ok(lengths),
        [only] => bail!("{only}"),
        [first, rest @ ..] => bail!("{first}, and {} more failed", rest.len()),
    }
}

/// Adds `data`, compressed, to the file at `path` in `root` when it is
/// `offset` bytes long, making it when that is 0; else returns its length,
/// 0 when there is none, leaving it as it is.
fn append(root: &Path, path: &str, offset: u64, data: &[u8]) -> Result<Option<u64>> {
    let (target, parent) = inside(root, path)?;
    if !folders(root, parent, offset == 0)? {
        return Ok(Some(0));
    }
    let mut file = match fs::File::options()
        .append(true)
        .create(offset == 0)
        .mode(0o600)
        // Never through a link, which could lead out of the folder.
        .custom_flags(libc::O_NOFOLLOW)
        .open(&target)
    {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Some(0)),
        result => result.with_context(|| format!("could not open {}", target.display()))?,
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        bail!("{} is not a file here", target.display());
    }
    if meta.len() != offset {
        return Ok(Some(meta.len()));
    }
    let mut decoder = ruzstd::decoding::StreamingDecoder::new(data)
        .map_err(|err| anyhow::anyhow!("could not read the bytes for {path}: {err}"))?;
    // Whole, so a failure part way leaves the copy as it was rather than
    // with a part of what was sent.
    let mut bytes = Vec::new();
    io::Read::read_to_end(&mut decoder, &mut bytes)
        .with_context(|| format!("could not read the bytes for {path}"))?;
    file.write_all(&bytes)
        .with_context(|| format!("could not write {}", target.display()))?;
    Ok(None)
}

/// The path at `path` in `root`, and its folder in `root`, when it is a
/// plain path inside it.
pub(super) fn inside<'a>(root: &Path, path: &'a str) -> Result<(PathBuf, &'a Path)> {
    let rel = Path::new(path);
    // Never the tree's `.git`, which ties it to tether's copy, nor a
    // repository's inside it, in any case, since a case-insensitive disk
    // takes `.GIT` for `.git`.
    let plain = rel
        .components()
        .all(|part| matches!(part, Component::Normal(name) if !name.eq_ignore_ascii_case(".git")));
    let Some(parent) = rel.parent().filter(|_| plain && !path.is_empty()) else {
        bail!("{path:?} is not a plain path inside the tree");
    };
    Ok((root.join(rel), parent))
}

/// Applies one change inside `root`, never through a link, so nothing
/// outside the tree is written or removed.
fn change_file(root: &Path, change: &Change) -> Result<()> {
    let (Change::File { path, .. }
    | Change::Link { path, .. }
    | Change::Removed { path }
    | Change::Append { path, .. }) = change;
    let (target, parent) = inside(root, path)?;
    match change {
        Change::Removed { .. } => {
            if !folders(root, parent, false)? {
                return Ok(());
            }
            match fs::symlink_metadata(&target) {
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                // Only files are removed; a folder goes once it is empty.
                Ok(meta) if meta.is_dir() => return Ok(()),
                Ok(_) => fs::remove_file(&target)
                    .with_context(|| format!("could not remove {}", target.display()))?,
                Err(err) => {
                    return Err(err)
                        .with_context(|| format!("could not look at {}", target.display()));
                }
            }
            // Empty folders are not mirrored.
            let mut dir = target.parent();
            while let Some(folder) = dir.filter(|folder| *folder != root) {
                if fs::remove_dir(folder).is_err() {
                    break;
                }
                dir = folder.parent();
            }
            Ok(())
        }
        Change::File { data, exec, .. } => {
            folders(root, parent, true)?;
            replace(&target, |temp| {
                let mut file = fs::File::options()
                    .write(true)
                    .create_new(true)
                    .mode(if *exec { 0o777 } else { 0o666 })
                    .open(temp)?;
                let mut decoder = ruzstd::decoding::StreamingDecoder::new(data.0.as_slice())
                    .map_err(|err| io::Error::other(err.to_string()))?;
                io::copy(&mut decoder, &mut file)?;
                Ok(())
            })
        }
        Change::Link { target: to, .. } => {
            folders(root, parent, true)?;
            replace(&target, |temp| std::os::unix::fs::symlink(to, temp))
        }
        // Only a folder's files grow, and write_folder takes those.
        Change::Append { .. } => bail!("{path:?} only grows in a tree's folder, not in the tree"),
    }
}

/// Whether each folder on the way to `rel` in `root` is a folder, not a
/// link, making those missing when `make` is set; failing on a file in the
/// way only then.
fn folders(root: &Path, rel: &Path, make: bool) -> Result<bool> {
    let mut dir = root.to_path_buf();
    for part in rel.components() {
        dir.push(part);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Err(err) if err.kind() == ErrorKind::NotFound && make => match fs::create_dir(&dir) {
                Err(err) if err.kind() != ErrorKind::AlreadyExists => {
                    return Err(err).with_context(|| format!("could not create {}", dir.display()));
                }
                _ => {}
            },
            _ if make => bail!("{} is not a folder here", dir.display()),
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// Puts what `make` writes at a name of its own beside `target` in its
/// place in one step, so `target` is never seen half written.
fn replace(target: &Path, make: impl FnOnce(&Path) -> io::Result<()>) -> Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let temp = target.with_file_name(format!(
        ".tether-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_file(&temp);
    let made = make(&temp)
        .with_context(|| format!("could not write {}", target.display()))
        .and_then(|()| {
            // A folder the server replaced with a file, once it is empty.
            if fs::symlink_metadata(target).is_ok_and(|meta| meta.is_dir()) {
                let _ = fs::remove_dir(target);
            }
            fs::rename(&temp, target)
                .with_context(|| format!("could not write {}", target.display()))
        });
    if made.is_err() {
        let _ = fs::remove_file(&temp);
    }
    made
}
