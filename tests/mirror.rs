//! The mirror, split at the link: the hub, run as the server runs it, with
//! the test standing in for a laptop on its relay's stdin and stdout; and a
//! real `tether connect` with the test standing in for the server's relay.
//! Each runs in a sandbox whose directory is its HOME, with real git
//! repositories in it. Linux only, as the server's side watches with
//! inotify.

#![cfg(target_os = "linux")]

mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{
    self, Ack, Busy, Change, Compared, Entry, Have, Held, Holding, Kept, Kind, Length, Made,
    Manifest, Message, Move, Outside, Place, Ref, Remote, Repo, Request, Returning, Since, Stood,
    Tip, Tree, TreeState, TreeStatus, Upstream, Writing,
};
use common::{Sandbox, copy_on_server, stdout};

/// The largest message the link takes, `link::MAX_MESSAGE`.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

/// Runs git in `dir` as the sandbox's user, and returns what it printed.
fn git(sandbox: &Sandbox, dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("HOME", &sandbox.dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim_end().to_owned()
}

fn head(sandbox: &Sandbox, dir: &Path) -> String {
    git(sandbox, dir, &["rev-parse", "HEAD"])
}

/// Whether the tree at `dir` has a branch checked out.
fn on_a_branch(dir: &Path) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["symbolic-ref", "-q", "HEAD"])
        .status()
        .unwrap()
        .success()
}

/// An empty commit in the tree at `dir`.
fn commit(sandbox: &Sandbox, dir: &Path, message: &str) {
    git(
        sandbox,
        dir,
        &["commit", "-q", "--allow-empty", "-m", message],
    );
}

/// A repository at `src/app` in the sandbox, outside the mirror's root, as
/// a pool's are, with a commit on main, which tracks `origin/main`, and a
/// second remote on this disk, `backup`, with a tracking ref of its own.
fn repo(sandbox: &Sandbox) -> PathBuf {
    let src = sandbox.dir.join("src/app");
    fs::create_dir_all(&src).unwrap();
    git(sandbox, &src, &["init", "-q", "-b", "main"]);
    git(
        sandbox,
        &src,
        &["remote", "add", "origin", "git@example.com:me/app.git"],
    );
    fs::write(src.join("README"), "one\n").unwrap();
    git(sandbox, &src, &["add", "README"]);
    git(sandbox, &src, &["commit", "-q", "-m", "one"]);
    git(
        sandbox,
        &src,
        &["update-ref", "refs/remotes/origin/main", "HEAD"],
    );
    git(
        sandbox,
        &src,
        &["branch", "-q", "--set-upstream-to=origin/main", "main"],
    );
    git(sandbox, &src, &["remote", "add", "backup", "/srv/app.git"]);
    git(
        sandbox,
        &src,
        &["update-ref", "refs/remotes/backup/main", "HEAD"],
    );
    src
}

/// A tree's path under the sandbox's `~/.treehouse`.
fn tree(sandbox: &Sandbox, pool: &str) -> PathBuf {
    sandbox.dir.join(".treehouse/app").join(pool).join("app")
}

/// Adds a tree of `src` at `path`, on a new `branch`, or detached.
fn add_tree(sandbox: &Sandbox, src: &Path, path: &Path, branch: Option<&str>) {
    let path = path.to_str().unwrap();
    match branch {
        Some(branch) => git(sandbox, src, &["worktree", "add", "-q", "-b", branch, path]),
        None => git(sandbox, src, &["worktree", "add", "-q", "--detach", path]),
    };
}

/// The server's git directory for `src`, as the mirror names it.
fn source(src: &Path) -> String {
    fs::canonicalize(src.join(".git"))
        .unwrap()
        .to_str()
        .unwrap()
        .into()
}

/// The commit the tree at `tree` has checked out.
fn git_head(tree: &Path) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(tree)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout).unwrap().trim_end().to_owned()
}

/// A laptop's answer to a catch-up: its copy at `head`, holding `files`
/// outside it, and nothing in the tree's folders.
fn manifest(head: String, files: Vec<Outside>) -> Ack {
    Ack {
        manifest: Some(Box::new(Manifest {
            head,
            files,
            folders: Vec::new(),
        })),
        ..Ack::default()
    }
}

/// One update as the laptop received it.
struct Update {
    id: u64,
    repo: Repo,
    bundle: Vec<u8>,
    /// The size of each piece the bundle came in.
    pieces: Vec<usize>,
}

struct Laptop {
    relay: Child,
    to_relay: ChildStdin,
    from_relay: Receiver<(u64, Request)>,
    /// The hub's acks to the requests this laptop sends it.
    acks: Receiver<(u64, Ack)>,
    /// The id this laptop's next request takes.
    id: u64,
    /// Trees this laptop says it left alone, as a folder it did not make.
    refused: Vec<PathBuf>,
    /// Whether it answers each catch-up itself, as a copy holding nothing
    /// outside HEAD, at the server's HEAD, and nothing in any folder, so a
    /// test sees only the requests that follow.
    catches_up: bool,
    /// The bytes it has read from the link so far.
    read: Arc<AtomicU64>,
}

/// The relay's stdout, read at most `per_ms` bytes a millisecond when set,
/// as over a slow network, counting what it reads.
struct Link {
    out: BufReader<std::process::ChildStdout>,
    per_ms: Option<usize>,
    read: Arc<AtomicU64>,
}

impl Read for Link {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = match self.per_ms {
            Some(per_ms) => {
                thread::sleep(Duration::from_millis(1));
                buf.len().min(per_ms)
            }
            None => buf.len(),
        };
        let n = self.out.read(&mut buf[..n])?;
        self.read.fetch_add(n as u64, Ordering::SeqCst);
        Ok(n)
    }
}

impl Laptop {
    fn start(sandbox: &Sandbox) -> Laptop {
        Laptop::start_reading(sandbox, None)
    }

    fn start_reading(sandbox: &Sandbox, per_ms: Option<usize>) -> Laptop {
        let mut relay = sandbox
            .tether(&["relay", "--from", "mac"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut to_relay = relay.stdin.take().unwrap();
        let mut stdout = BufReader::new(relay.stdout.take().unwrap());
        wire::expect_hello(&mut stdout);
        writeln!(to_relay, "{}", wire::HELLO).unwrap();
        let (requests, from_relay) = mpsc::channel();
        let (answers, acks) = mpsc::channel();
        let read = Arc::new(AtomicU64::new(0));
        let mut link = Link {
            out: stdout,
            per_ms,
            read: Arc::clone(&read),
        };
        thread::spawn(move || {
            let mut reader = wire::Reader::default();
            while let Some(message) = reader.read(&mut link) {
                match message {
                    Message::Request { id, request } => drop(requests.send((id, request))),
                    Message::Ack { id, ack } => drop(answers.send((id, ack))),
                }
            }
        });
        Laptop {
            relay,
            to_relay,
            from_relay,
            acks,
            id: 1_000_000,
            refused: Vec::new(),
            catches_up: true,
            read,
        }
    }

    fn next(&mut self, within: Duration) -> (u64, Request) {
        self.recv(within).expect("no request reached the laptop")
    }

    /// The next request within `within`, past those of a catch-up it
    /// answers itself.
    fn recv(&mut self, within: Duration) -> Option<(u64, Request)> {
        let deadline = Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let (id, request) = self.from_relay.recv_timeout(left).ok()?;
            match request {
                Request::MirrorManifest { tree, .. } if self.catches_up => {
                    let head = git_head(Path::new(&tree));
                    self.ack(id, manifest(head, Vec::new()));
                }
                Request::MirrorCaughtUp { .. } if self.catches_up => self.ack(id, Ack::default()),
                request => return Some((id, request)),
            }
        }
    }

    fn ack(&mut self, id: u64, ack: Ack) {
        let frame = wire::frame_on(wire::BULK, &Message::Ack { id, ack });
        self.to_relay.write_all(&frame).unwrap();
    }

    /// Sends the hub `request`, as a laptop handing trees back does, and
    /// returns its ack.
    fn ask(&mut self, request: Request) -> Ack {
        self.id += 1;
        let id = self.id;
        let frame = wire::frame_on(wire::BULK, &Message::Request { id, request });
        self.to_relay.write_all(&frame).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok((acked, ack)) = self.acks.recv_timeout(Duration::from_millis(50)) {
                assert_eq!(acked, id, "{ack:?}");
                return ack;
            }
            assert!(Instant::now() < deadline, "the hub did not answer {id}");
        }
    }

    /// Answers the hub's hello as a laptop holding `holding`, with the
    /// mirror on, or with it off for `None`.
    fn hello(&mut self, sandbox: &Sandbox, holding: Option<Vec<Have>>) {
        match self.next(Duration::from_secs(5)) {
            (id, Request::MirrorHello { home }) => {
                assert_eq!(Path::new(&home), sandbox.dir);
                self.ack(
                    id,
                    Ack {
                        holding,
                        ..Ack::default()
                    },
                );
            }
            (_, other) => panic!("expected the mirror's hello, got {other:?}"),
        }
    }

    /// Reads the next update, with its bundle's pieces, acking each piece
    /// but not the update.
    fn receive(&mut self, within: Duration) -> Update {
        let mut bundle = Vec::new();
        let mut pieces = Vec::new();
        loop {
            match self.next(within) {
                (id, Request::MirrorPiece { offset, data, .. }) => {
                    assert_eq!(offset, bundle.len() as u64);
                    pieces.push(data.len());
                    bundle.extend(data);
                    self.ack(id, Ack::default());
                }
                (id, Request::Mirror { repo, bundle: len }) => {
                    assert_eq!(len, bundle.len() as u64);
                    return Update {
                        id,
                        repo,
                        bundle,
                        pieces,
                    };
                }
                (_, other) => panic!("expected a mirror update, got {other:?}"),
            }
        }
    }

    /// Unbundles `update`'s bundle into `copy`, which fails when the bundle
    /// needs commits the copy lacks, and acks it with each tree in step,
    /// or left alone when it is in `refused`.
    fn answer(&mut self, sandbox: &Sandbox, copy: &Path, update: &Update) {
        if !update.bundle.is_empty() {
            let file = sandbox.dir.join("update.bundle");
            fs::write(&file, &update.bundle).unwrap();
            git(
                sandbox,
                copy,
                &["bundle", "unbundle", file.to_str().unwrap()],
            );
        }
        let trees = update
            .repo
            .trees
            .iter()
            .map(|tree| TreeStatus {
                path: tree.path.clone(),
                branch: tree.branch.clone(),
                oid: tree.oid.clone(),
                state: if self
                    .refused
                    .iter()
                    .any(|path| Path::new(&tree.path) == path)
                {
                    TreeState::Refused("a folder tether did not make is at this path".into())
                } else {
                    TreeState::InStep
                },
                stale: false,
                skipped: Vec::new(),
                caught_up: None,
            })
            .collect();
        self.ack(
            update.id,
            Ack {
                trees,
                ..Ack::default()
            },
        );
    }

    /// Answers the catch-up that follows a tree put in place, which finds
    /// nothing to send, so what the test does next is not held up behind it.
    fn caught_up(&mut self) {
        loop {
            match self.from_relay.recv_timeout(Duration::from_secs(5)) {
                Ok((id, Request::MirrorManifest { tree, .. })) => {
                    self.ack(id, manifest(git_head(Path::new(&tree)), Vec::new()));
                }
                Ok((id, Request::MirrorCaughtUp { .. })) => {
                    self.ack(id, Ack::default());
                    return;
                }
                other => panic!("expected a catch-up, got {other:?}"),
            }
        }
    }

    /// Receives and answers the next update.
    fn update(&mut self, sandbox: &Sandbox, copy: &Path, within: Duration) -> Update {
        let update = self.receive(within);
        self.answer(sandbox, copy, &update);
        update
    }
}

impl Drop for Laptop {
    fn drop(&mut self) {
        let _ = self.relay.kill();
        let _ = self.relay.wait();
    }
}

fn server(test: &str) -> Sandbox {
    let sandbox = Sandbox::new(test);
    fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    sandbox.fake("systemctl", "exit 1");
    sandbox
}

/// A server with the repository and one tree of it, on `feature`, and an
/// empty bare repository standing in for the laptop's copy.
fn server_with_a_tree(test: &str) -> (Sandbox, PathBuf, PathBuf, PathBuf) {
    let sandbox = server(test);
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    (sandbox, src, one, copy)
}

/// An empty bare repository, the fake laptop's copy.
fn bare(sandbox: &Sandbox) -> PathBuf {
    let copy = sandbox.dir.join("laptop.git");
    git(
        sandbox,
        &sandbox.dir,
        &["init", "-q", "--bare", copy.to_str().unwrap()],
    );
    copy
}

fn find<'a>(repo: &'a Repo, path: &Path) -> Option<&'a Tree> {
    repo.trees.iter().find(|tree| Path::new(&tree.path) == path)
}

#[test]
fn the_servers_trees_reach_a_laptop_with_the_mirror_on_and_follow_each_commit() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-hub");
    let two = tree(&sandbox, "2");
    add_tree(&sandbox, &src, &two, None);
    git(
        &sandbox,
        &src,
        &["branch", "-q", "--set-upstream-to=backup/main", "feature"],
    );

    let mut laptop = Laptop::start(&sandbox);
    laptop.refused.push(two.clone());
    laptop.hello(&sandbox, Some(Vec::new()));
    let first = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let (repo, bundle) = (first.repo, first.bundle);
    let head = head(&sandbox, &src);
    // The tracking ref of main's upstream crosses, in the bundle too; the
    // remote on this disk, its tracking ref and the upstream on it do not.
    assert_eq!(
        repo.tracking,
        [Ref {
            name: "refs/remotes/origin/main".into(),
            oid: head.clone(),
        }]
    );
    let header = String::from_utf8_lossy(&bundle[..bundle.len().min(4096)]).into_owned();
    assert!(header.contains(" refs/remotes/origin/main\n"), "{header}");
    assert!(!header.contains("backup"), "{header}");
    let remotes: Vec<&str> = repo.remotes.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(remotes, ["origin"]);
    let upstream = |name: &str| {
        let branch = repo.branches.iter().find(|b| b.name == name).unwrap();
        branch.upstream.clone()
    };
    assert_eq!(
        upstream("main"),
        Some(Upstream {
            remote: "origin".into(),
            merge: "refs/heads/main".into(),
        })
    );
    assert_eq!(upstream("feature"), None);
    assert_eq!(
        find(&repo, &one),
        Some(&Tree {
            path: one.to_str().unwrap().into(),
            branch: Some("feature".into()),
            oid: head.clone(),
        })
    );
    assert_eq!(find(&repo, &two).unwrap().branch, None, "the detached HEAD");
    let mut names: Vec<&str> = repo.branches.iter().map(|b| b.name.as_str()).collect();
    names.sort();
    assert_eq!(names, ["feature", "main"]);
    assert_eq!(repo.remotes[0].url, "git@example.com:me/app.git");

    // A commit not pushed anywhere, and only it crosses: the copy, which
    // holds the first, unbundles it.
    commit(&sandbox, &one, "two");
    let committed = Instant::now();
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(2));
    assert!(committed.elapsed() < Duration::from_secs(2));
    // A bundle's header lists each commit it needs the copy to have.
    let header =
        String::from_utf8_lossy(&update.bundle[..update.bundle.len().min(4096)]).into_owned();
    assert!(header.contains(&format!("\n-{head}")), "{header}");
    let next = self::head(&sandbox, &one);
    assert_ne!(next, head);
    assert_eq!(find(&update.repo, &one).unwrap().oid, next);

    // Each tree as the laptop last said, the one it left alone by why.
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(status.contains("mirror to mac: 2 trees"), "{status}");
    assert!(
        status.contains(&format!(
            "{}: on feature at {}, in step",
            one.display(),
            &next[..10]
        )),
        "{status}"
    );
    assert!(
        status.contains(&format!(
            "{}: detached at {}, left alone: a folder tether did not make",
            two.display(),
            &head[..10]
        )),
        "{status}"
    );

    // Work on a branch no tree has checked out crosses too.
    let spare = git(
        &sandbox,
        &src,
        &[
            "commit-tree",
            "-p",
            &next,
            "-m",
            "spare",
            &format!("{next}^{{tree}}"),
        ],
    );
    git(&sandbox, &src, &["update-ref", "refs/heads/spare", &spare]);
    let mut repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    while !repo
        .branches
        .iter()
        .any(|b| b.name == "spare" && b.oid == spare)
    {
        repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    }
    // And a commit on a detached HEAD that no branch holds, which moves no
    // branch, only that tree's HEAD.
    commit(&sandbox, &two, "detached");
    let detached = self::head(&sandbox, &two);
    let mut repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    while find(&repo, &two).unwrap().oid != detached {
        repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    }
    for oid in [&spare, &detached] {
        git(
            &sandbox,
            &copy,
            &["cat-file", "-e", &format!("{oid}^{{commit}}")],
        );
    }

    // A new tree, and one removed.
    let three = tree(&sandbox, "3");
    add_tree(&sandbox, &src, &three, Some("other"));
    let mut repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    // Made in steps, so it may take one update more to arrive whole.
    while find(&repo, &three).is_none() {
        repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    }
    git(
        &sandbox,
        &src,
        &["worktree", "remove", two.to_str().unwrap()],
    );
    let mut repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    while find(&repo, &two).is_some() {
        repo = laptop.update(&sandbox, &copy, Duration::from_secs(2)).repo;
    }
    assert!(find(&repo, &one).is_some());
}

#[test]
fn a_laptop_with_the_mirror_off_is_sent_nothing() {
    let (sandbox, _, one, _) = server_with_a_tree("mirror-off");

    let mut laptop = Laptop::start(&sandbox);
    // Not even a catch-up, so none is answered out of sight.
    laptop.catches_up = false;
    laptop.hello(&sandbox, None);
    commit(&sandbox, &one, "two");
    assert!(
        laptop.hears_nothing(Duration::from_secs(1)),
        "the hub sent a laptop with the mirror off something"
    );
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(
        status.contains("mirror to mac: off: the mirror is off there"),
        "{status}"
    );
}

#[test]
fn a_laptop_that_holds_a_repositorys_commits_is_sent_none_of_them_again() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-holding");
    let head = head(&sandbox, &one);

    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(
        &sandbox,
        Some(vec![Have {
            source: source(&src),
            oids: vec![head.clone()],
        }]),
    );
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    assert!(update.bundle.is_empty(), "{:?}", update.pieces);
    assert_eq!(find(&update.repo, &one).unwrap().oid, head);
}

#[test]
fn a_repository_has_one_update_crossing_at_a_time_and_the_next_carries_the_latest() {
    let (sandbox, _, one, copy) = server_with_a_tree("mirror-serial");
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));

    commit(&sandbox, &one, "two");
    let crossing = laptop.receive(Duration::from_secs(2));
    commit(&sandbox, &one, "three");
    let latest = head(&sandbox, &one);
    assert!(
        laptop.hears_nothing(Duration::from_secs(1)),
        "the hub sent a second update of the repository before the first was answered"
    );
    laptop.answer(&sandbox, &copy, &crossing);
    let next = laptop.update(&sandbox, &copy, Duration::from_secs(2));
    assert_eq!(find(&next.repo, &one).unwrap().oid, latest);
}

#[test]
fn a_first_copy_larger_than_a_message_crosses_in_pieces() {
    let sandbox = server("mirror-pieces");
    let src = repo(&sandbox);
    // Random, so git cannot pack it smaller.
    let mut noise = Vec::new();
    fs::File::open("/dev/urandom")
        .unwrap()
        .take(24 * 1024 * 1024)
        .read_to_end(&mut noise)
        .unwrap();
    fs::write(src.join("noise"), &noise).unwrap();
    git(&sandbox, &src, &["add", "noise"]);
    git(&sandbox, &src, &["commit", "-q", "-m", "noise"]);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);

    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(30));
    assert!(update.pieces.len() > 1, "{:?}", update.pieces);
    assert!(
        update.pieces.iter().all(|&len| len < MAX_MESSAGE),
        "{:?}",
        update.pieces
    );
    let head = head(&sandbox, &one);
    git(
        &sandbox,
        &copy,
        &["cat-file", "-e", &format!("{head}:noise")],
    );
}

/// zstd-compressed bytes, as a saved file crosses.
fn unpack(data: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    ruzstd::decoding::StreamingDecoder::new(data)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

fn pack(bytes: &[u8]) -> Vec<u8> {
    ruzstd::encoding::compress_to_vec(bytes, ruzstd::encoding::CompressionLevel::Fastest)
}

/// A file's path in a change.
fn changed(change: &Change) -> &str {
    match change {
        Change::File { path, .. }
        | Change::Link { path, .. }
        | Change::Removed { path }
        | Change::Append { path, .. } => path,
    }
}

impl Laptop {
    /// Reads the next batch of saved files, for the tree at `tree`, and
    /// takes it.
    fn files(&mut self, tree: &Path, within: Duration) -> Vec<Change> {
        match self.next(within) {
            (
                id,
                Request::MirrorFiles {
                    tree: at, changes, ..
                },
            ) => {
                assert_eq!(Path::new(&at), tree);
                self.ack(id, Ack::default());
                changes
            }
            (_, other) => panic!("expected a batch of files, got {other:?}"),
        }
    }

    /// Takes batches of files until one changes `path`, and returns that
    /// change.
    fn file(&mut self, tree: &Path, path: &str, within: Duration) -> Change {
        let deadline = Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let changes = self.files(tree, left);
            if let Some(change) = changes.into_iter().rev().find(|c| changed(c) == path) {
                return change;
            }
        }
    }

    /// Whether nothing reaches the laptop for a while.
    fn hears_nothing(&mut self, within: Duration) -> bool {
        self.recv(within).is_none()
    }
}

/// A server with a tree whose repository ignores `node_modules/`, its copy
/// in place on a fake laptop with the mirror on.
fn server_with_a_mirrored_tree(test: &str) -> (Sandbox, PathBuf, Laptop) {
    let sandbox = server(test);
    let src = repo(&sandbox);
    fs::write(src.join(".gitignore"), "node_modules/\n").unwrap();
    git(&sandbox, &src, &["add", ".gitignore"]);
    git(&sandbox, &src, &["commit", "-q", "-m", "ignore"]);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    laptop.caught_up();
    (sandbox, one, laptop)
}

#[test]
fn a_file_saved_in_a_tree_reaches_the_laptop_within_2_s_and_one_removed_goes_too() {
    let (_sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-files");

    // A tracked file, edited.
    let saved = Instant::now();
    fs::write(one.join("README"), "edited\n").unwrap();
    let change = laptop.file(&one, "README", Duration::from_secs(2));
    assert!(
        saved.elapsed() < Duration::from_secs(2),
        "{:?}",
        saved.elapsed()
    );
    let Change::File { data, exec, .. } = change else {
        panic!("{change:?}");
    };
    assert_eq!(unpack(&data), b"edited\n");
    assert!(!exec);

    // A new file in a new folder, then removed, folder and all.
    fs::create_dir_all(one.join("src/deep")).unwrap();
    fs::write(one.join("src/deep/new.rs"), "fn main() {}\n").unwrap();
    let change = laptop.file(&one, "src/deep/new.rs", Duration::from_secs(2));
    assert!(matches!(change, Change::File { .. }), "{change:?}");
    fs::remove_dir_all(one.join("src")).unwrap();
    let change = laptop.file(&one, "src/deep/new.rs", Duration::from_secs(2));
    assert_eq!(
        change,
        Change::Removed {
            path: "src/deep/new.rs".into()
        }
    );

    // Made executable, then a link.
    let script = one.join("run.sh");
    fs::write(&script, "#!/bin/sh\n").unwrap();
    laptop.file(&one, "run.sh", Duration::from_secs(2));
    fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let change = laptop.file(&one, "run.sh", Duration::from_secs(2));
    assert!(
        matches!(change, Change::File { exec: true, .. }),
        "{change:?}"
    );
    std::os::unix::fs::symlink("run.sh", one.join("go")).unwrap();
    let change = laptop.file(&one, "go", Duration::from_secs(2));
    assert_eq!(
        change,
        Change::Link {
            path: "go".into(),
            target: "run.sh".into()
        }
    );

    // A rename is the old path removed and the new one saved.
    fs::rename(&script, one.join("start.sh")).unwrap();
    let mut changes = Vec::new();
    while !changes.iter().any(|c| changed(c) == "start.sh") {
        changes.extend(laptop.files(&one, Duration::from_secs(2)));
    }
    assert!(
        changes.contains(&Change::Removed {
            path: "run.sh".into()
        }),
        "{changes:?}"
    );

    // Saved again unchanged, so not sent again.
    fs::write(one.join("README"), "edited\n").unwrap();
    assert!(laptop.hears_nothing(Duration::from_secs(1)));

    // What git ignores never crosses, nor do its folders' files later.
    fs::create_dir_all(one.join("node_modules/pkg")).unwrap();
    fs::write(one.join("node_modules/pkg/index.js"), "x\n").unwrap();
    thread::sleep(Duration::from_millis(300));
    fs::write(one.join("node_modules/pkg/index.js"), "y\n").unwrap();
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
}

#[test]
fn a_burst_of_saves_goes_in_a_batch_or_two_with_each_files_last_bytes() {
    let (_sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-burst");
    let started = Instant::now();
    // Saved while the laptop takes each batch as it comes, so only the
    // wait for the saves to go quiet keeps them together.
    let saving = {
        let one = one.clone();
        thread::spawn(move || {
            for round in 0..20 {
                for n in 0..10 {
                    fs::write(one.join(format!("f{n}")), format!("{round}\n")).unwrap();
                }
                thread::sleep(Duration::from_millis(10));
            }
        })
    };
    let mut last = std::collections::BTreeMap::new();
    let mut batches = 0;
    while last.len() < 10 || last.values().any(|bytes| bytes != b"19\n") {
        for change in laptop.files(&one, Duration::from_secs(2)) {
            if let Change::File { path, data, .. } = change {
                last.insert(path, unpack(&data));
            }
        }
        batches += 1;
    }
    saving.join().unwrap();
    assert!(batches <= 2, "{batches} batches");
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn a_file_too_large_is_named_in_mirror_status_and_a_gitignore_change_catches_the_tree_up() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-large");
    // Random, so it cannot compress under the cap.
    let mut noise = Vec::new();
    fs::File::open("/dev/urandom")
        .unwrap()
        .take(33 * 1024 * 1024)
        .read_to_end(&mut noise)
        .unwrap();
    fs::write(one.join("big.bin"), &noise).unwrap();
    fs::write(one.join("small"), "small\n").unwrap();
    // The small file goes first, not held up behind the large one.
    let change = laptop.file(&one, "small", Duration::from_secs(2));
    assert!(matches!(change, Change::File { .. }), "{change:?}");
    // Compressing 33 MiB takes a debug build a while.
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut status = String::new();
    while !status.contains("    not sent, over 32 MiB compressed: big.bin\n") {
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(200));
        status = stdout(&sandbox.run(&["mirror", "status"]));
    }
    // Saved where git ignores it, so not sent.
    fs::create_dir_all(one.join("node_modules/pkg")).unwrap();
    fs::write(one.join("node_modules/pkg/index.js"), "x\n").unwrap();
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    assert!(!status.contains("may be missing"), "{status}");

    // A folder git ignored until now may hold files the laptop lacks, so
    // the tree is marked and caught up at once, with only what it lacks.
    laptop.catches_up = false;
    fs::write(one.join(".gitignore"), "").unwrap();
    let (id, request) = laptop.next(Duration::from_secs(2));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(
        status.contains(
            ", in step; some files saved on the server may be missing from the laptop until a catch-up"
        ),
        "{status}"
    );
    let small = Outside {
        path: "small".into(),
        held: Some(Held {
            hash: *blake3::hash(b"small\n").as_bytes(),
            kind: Kind::File,
        }),
    };
    laptop.ack(id, manifest(head(&sandbox, &one), vec![small]));
    let mut sent = Vec::new();
    loop {
        match laptop.next(Duration::from_secs(120)) {
            (id, Request::MirrorFiles { changes, .. }) => {
                sent.extend(changes.iter().map(|change| changed(change).to_owned()));
                laptop.ack(id, Ack::default());
            }
            (id, Request::MirrorCaughtUp { .. }) => {
                laptop.ack(id, Ack::default());
                break;
            }
            (_, other) => panic!("expected the catch-up's files, got {other:?}"),
        }
    }
    sent.sort();
    assert_eq!(sent, [".gitignore", "node_modules/pkg/index.js"]);
    wait_for_mirror_status(&sandbox, &|status| !status.contains("may be missing"));
}

/// Waits for `tether mirror status` on the server to say what `wanted`
/// looks for, as the hub marks a tree a moment after the laptop answers.
fn wait_for_mirror_status(sandbox: &Sandbox, wanted: &dyn Fn(&str) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = stdout(&sandbox.run(&["mirror", "status"]));
        if wanted(&status) {
            return;
        }
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn text_copied_on_the_server_overtakes_a_large_file_crossing_to_the_laptop() {
    let sandbox = server("mirror-overtake");
    // Installed where the sandbox's PATH finds it, so the relay adds the
    // clipboard's stand-ins beside it.
    sandbox.install_tether();
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    // 4 MB a second, so a few MB take a while to cross.
    let mut laptop = Laptop::start_reading(&sandbox, Some(4 * 1024));
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(30));
    laptop.caught_up();

    let mut noise = Vec::new();
    fs::File::open("/dev/urandom")
        .unwrap()
        .take(6 * 1024 * 1024)
        .read_to_end(&mut noise)
        .unwrap();
    let before = laptop.read.load(Ordering::SeqCst);
    fs::write(one.join("large.bin"), &noise).unwrap();
    // Well under way, and far from done.
    let deadline = Instant::now() + Duration::from_secs(60);
    while laptop.read.load(Ordering::SeqCst) < before + 1024 * 1024 {
        assert!(Instant::now() < deadline, "the file never started crossing");
        thread::sleep(Duration::from_millis(10));
    }
    let copied = Instant::now();
    copy_on_server(&sandbox, None, b"pasted at once");
    let (id, request) = laptop.next(Duration::from_secs(5));
    let took = copied.elapsed();
    let Request::Clipboard { clip } = request else {
        panic!("expected the copy before the file, got {request:?}");
    };
    assert_eq!(clip.data, b"pasted at once");
    assert!(took < Duration::from_millis(500), "took {took:?}");
    laptop.ack(id, Ack::default());
    let change = laptop.file(&one, "large.bin", Duration::from_secs(10));
    let Change::File { data, .. } = change else {
        panic!("{change:?}");
    };
    assert_eq!(unpack(&data), noise);
}

#[test]
fn bench_times_a_save_until_a_laptop_with_the_mirror_on_takes_it() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-bench");
    let bench = {
        let mut cmd = sandbox.tether(&["bench", "--window", "1"]);
        thread::spawn(move || cmd.output().unwrap())
    };
    let mut probed = false;
    // An agent at work in the idle window, which opens with the first
    // usage asked, whose files cross then.
    let mut agent = None;
    while !bench.is_finished() {
        let Some((id, request)) = laptop.recv(Duration::from_millis(100)) else {
            continue;
        };
        let ack = match request {
            Request::Usage => {
                let one = one.clone();
                agent.get_or_insert_with(|| {
                    thread::spawn(move || {
                        for n in 0..3 {
                            fs::write(one.join("work"), format!("{n}\n")).unwrap();
                            thread::sleep(Duration::from_millis(300));
                        }
                    })
                });
                Ack {
                    laptop_cpu_us: Some(0),
                    mirror_cpu_us: Some(0),
                    ..Ack::default()
                }
            }
            Request::Sample => {
                let mut sample = vec![0; 1_000_000];
                blake3::Hasher::new().finalize_xof().fill(&mut sample);
                Ack {
                    image: Some(sample),
                    ..Ack::default()
                }
            }
            // The probe's own tree, which the hub mirrors as it does one
            // under the roots, in place here.
            Request::Mirror { repo, .. } => Ack {
                trees: repo
                    .trees
                    .iter()
                    .map(|tree| TreeStatus {
                        path: tree.path.clone(),
                        branch: tree.branch.clone(),
                        oid: tree.oid.clone(),
                        state: TreeState::InStep,
                        stale: false,
                        skipped: Vec::new(),
                        caught_up: None,
                    })
                    .collect(),
                ..Ack::default()
            },
            Request::MirrorFiles { tree, .. } => {
                if Path::new(&tree) != one {
                    assert!(
                        Path::new(&tree).starts_with(sandbox.dir.join(".local/state/tether/probe")),
                        "{tree}"
                    );
                    probed = true;
                }
                Ack::default()
            }
            _ => Ack::default(),
        };
        laptop.ack(id, ack);
    }
    agent.unwrap().join().unwrap();
    let out = bench.join().unwrap();
    let report = stdout(&out);
    assert!(probed, "{report}");
    let line = |name: &str| {
        report
            .lines()
            .find(|line| line.starts_with(name))
            .unwrap_or_else(|| panic!("no {name} line: {report}"))
    };
    let save = line("mirror save");
    assert!(save.contains("a save in "), "{report}");
    assert!(save.contains("budget 2000.0 ms"), "{report}");
    assert!(save.ends_with(" ok"), "{report}");
    // The agent's files count as the mirror's use, not as idle messages.
    assert!(line("idle messages").contains(" 0 B a minute"), "{report}");
    assert!(!line("mirror use").contains(" 0 B a minute"), "{report}");
}

#[test]
fn a_file_saved_before_the_laptop_has_its_tree_in_place_goes_once_it_is() {
    let sandbox = server("mirror-files-wait");
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    // The tree is crossing, and not yet in place there.
    let update = laptop.receive(Duration::from_secs(5));
    fs::write(one.join("early"), "early\n").unwrap();
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    laptop.answer(&sandbox, &copy, &update);
    let change = laptop.file(&one, "early", Duration::from_secs(2));
    let Change::File { data, .. } = change else {
        panic!("{change:?}");
    };
    assert_eq!(unpack(&data), b"early\n");
}

#[test]
fn a_batch_the_laptop_could_not_write_marks_its_tree_until_the_catch_up_that_follows() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-files-failed");
    fs::write(one.join("notes"), "notes\n").unwrap();
    match laptop.next(Duration::from_secs(2)) {
        (id, Request::MirrorFiles { .. }) => laptop.ack(
            id,
            Ack {
                error: Some("the disk is full".into()),
                ..Ack::default()
            },
        ),
        (_, other) => panic!("expected a batch of files, got {other:?}"),
    }
    wait_for_mirror_status(&sandbox, &|status| {
        status.contains("may be missing from the laptop")
    });
    // Caught up at once, without waiting for the laptop to join again.
    let change = laptop.file(&one, "notes", Duration::from_secs(2));
    assert!(matches!(change, Change::File { .. }), "{change:?}");
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    wait_for_mirror_status(&sandbox, &|status| !status.contains("may be missing"));
}

/// `n` paths, each `len` bytes, by number.
fn long_names(n: usize, len: usize) -> impl Iterator<Item = String> {
    (0..n).map(move |i| format!("{i:0len$}"))
}

#[test]
fn files_whose_paths_or_link_targets_pass_a_message_cross_in_several_batches() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-files-batches");
    // Each sent whole, and all of them together over the largest message
    // the link takes, many times the largest batch.
    let count = MAX_MESSAGE / 3_500 + 1_000;
    let staging = sandbox.dir.join("staging");
    let take_all = |laptop: &mut Laptop, want: &dyn Fn(&Change) -> bool| {
        let mut seen = 0;
        while seen < count {
            let Some((id, request)) = laptop.recv(Duration::from_secs(15)) else {
                let status = stdout(&sandbox.run(&["mirror", "status"]));
                panic!("{seen} of {count} crossed:\n{status}");
            };
            let Request::MirrorFiles { changes, .. } = request else {
                panic!("expected a batch of files, got {request:?}");
            };
            laptop.ack(id, Ack::default());
            seen += changes.iter().filter(|change| want(change)).count();
        }
        assert_eq!(seen, count);
    };

    // Links with long targets, short paths, moved in at once.
    let links = staging.join("links");
    fs::create_dir_all(&links).unwrap();
    for (i, target) in long_names(count, 3_500).enumerate() {
        std::os::unix::fs::symlink(target, links.join(i.to_string())).unwrap();
    }
    fs::rename(&links, one.join("links")).unwrap();
    take_all(
        &mut laptop,
        &|change| matches!(change, Change::Link { target, .. } if target.len() == 3_500),
    );

    // Files at long paths, moved in, then out again, so each is removed.
    let folder = (0..13).map(|n| format!("{n:0250}")).collect::<PathBuf>();
    let deep = staging.join("deep");
    fs::create_dir_all(deep.join(&folder)).unwrap();
    for name in long_names(count, 250) {
        fs::write(deep.join(&folder).join(name), "").unwrap();
    }
    fs::rename(&deep, one.join("deep")).unwrap();
    take_all(&mut laptop, &|change| matches!(change, Change::File { .. }));
    fs::rename(one.join("deep"), &deep).unwrap();
    take_all(
        &mut laptop,
        &|change| matches!(change, Change::Removed { path } if path.len() > 3_500),
    );

    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(!status.contains("may be missing"), "{status}");
}

/// The name Claude and keel give a tree's folders.
fn key(tree: &Path) -> String {
    tree.to_str().unwrap().replace(['/', '.'], "-")
}

/// The tree's Claude transcripts, keel run and keel archive on this machine.
fn transcripts(sandbox: &Sandbox, tree: &Path) -> PathBuf {
    sandbox.dir.join(".claude/projects").join(key(tree))
}

fn run_folder(sandbox: &Sandbox, tree: &Path) -> PathBuf {
    sandbox.dir.join(".local/state/keel/runs").join(key(tree))
}

fn archive(sandbox: &Sandbox, tree: &Path) -> PathBuf {
    sandbox
        .dir
        .join(".local/state/keel/runs/archive")
        .join(key(tree))
}

/// Appends `text` to the file at `path`, as Claude adds a line.
fn append(path: &Path, text: &str) {
    fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

/// A tree's folders as the fake laptop holds them, by their paths, with
/// each change applied as the real laptop applies it.
#[derive(Default)]
struct Copies(std::collections::BTreeMap<PathBuf, Vec<u8>>);

impl Copies {
    /// Applies `changes` in `folder`, and returns each append that found
    /// its copy at another length.
    fn apply(&mut self, folder: &Path, changes: &[Change]) -> Vec<Length> {
        let mut lengths = Vec::new();
        for change in changes {
            let at = folder.join(changed(change));
            match change {
                Change::File { data, .. } => {
                    self.0.insert(at, unpack(data));
                }
                Change::Removed { .. } => {
                    self.0.remove(&at);
                }
                Change::Append { path, offset, data } => {
                    let len = self.0.get(&at).map_or(0, |bytes| bytes.len() as u64);
                    if len != *offset {
                        lengths.push(Length {
                            path: path.clone(),
                            len,
                        });
                        continue;
                    }
                    self.0.entry(at).or_default().extend(unpack(data));
                }
                Change::Link { .. } => panic!("a link in a folder: {change:?}"),
            }
        }
        lengths
    }

    fn get(&self, path: &Path) -> Option<&[u8]> {
        self.0.get(path).map(Vec::as_slice)
    }
}

impl Laptop {
    /// Reads the next batch of a tree's folder's changes, without acking
    /// it.
    fn folder_batch(&mut self, within: Duration) -> (u64, PathBuf, Vec<Change>) {
        match self.next(within) {
            (
                id,
                Request::MirrorFolder {
                    folder, changes, ..
                },
            ) => (id, PathBuf::from(folder), changes),
            (_, other) => panic!("expected a folder's changes, got {other:?}"),
        }
    }

    /// Takes batches of folders' changes into `copies` until `done` says
    /// they hold what is wanted, and returns every change taken.
    fn take_until(
        &mut self,
        copies: &mut Copies,
        within: Duration,
        done: &dyn Fn(&Copies) -> bool,
    ) -> Vec<Change> {
        let deadline = Instant::now() + within;
        let mut taken = Vec::new();
        while !done(copies) {
            let left = deadline.saturating_duration_since(Instant::now());
            let (id, folder, changes) = self.folder_batch(left);
            let lengths = copies.apply(&folder, &changes);
            self.ack(
                id,
                Ack {
                    lengths,
                    ..Ack::default()
                },
            );
            taken.extend(changes);
        }
        taken
    }

    /// Takes batches of folders' changes into `copies` until none comes
    /// for a while, as a folder made is both listed and watched, so a file
    /// written in it as it is made may cross twice; returns every change
    /// taken.
    fn settle(&mut self, copies: &mut Copies) -> Vec<Change> {
        let mut taken = Vec::new();
        while let Some((id, request)) = self.recv(Duration::from_millis(700)) {
            let Request::MirrorFolder {
                folder, changes, ..
            } = request
            else {
                panic!("expected a folder's changes, got {request:?}");
            };
            let lengths = copies.apply(Path::new(&folder), &changes);
            self.ack(
                id,
                Ack {
                    lengths,
                    ..Ack::default()
                },
            );
            taken.extend(changes);
        }
        taken
    }
}

/// Whether `copies` holds the file at `path` byte for byte.
fn holds(copies: &Copies, path: &Path) -> bool {
    fs::read(path)
        .ok()
        .is_some_and(|bytes| copies.get(path) == Some(bytes.as_slice()))
}

#[test]
fn a_transcript_reaches_the_laptop_and_each_reply_sends_only_the_lines_added() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-transcript");
    let folder = transcripts(&sandbox, &one);
    let session = folder.join("5eb6a744.jsonl");
    let mut copies = Copies::default();

    // A first session, in a folder the tree did not have.
    fs::create_dir_all(&folder).unwrap();
    append(&session, "{\"type\":\"user\"}\n");
    let started = Instant::now();
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));
    assert!(started.elapsed() < Duration::from_secs(2));
    laptop.settle(&mut copies);

    // A reply carries only its own line, at the length the copy has.
    let before = fs::metadata(&session).unwrap().len();
    append(&session, "{\"type\":\"assistant\"}\n");
    let taken = laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));
    let [Change::Append { path, offset, data }] = taken.as_slice() else {
        panic!("{taken:?}");
    };
    assert_eq!((path.as_str(), *offset), ("5eb6a744.jsonl", before));
    assert_eq!(unpack(data), b"{\"type\":\"assistant\"}\n");

    // A line half written waits for its end.
    append(&session, "{\"type\":");
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    append(&session, "\"user\"}\n");
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));

    // The rest of the session folder: a subagent's transcript, and its
    // metadata and tool results whole.
    let subagents = folder.join("5eb6a744/subagents");
    fs::create_dir_all(&subagents).unwrap();
    let agent = subagents.join("agent-a1.jsonl");
    append(&agent, "{\"agent\":1}\n");
    let meta = subagents.join("agent-a1.meta.json");
    fs::write(&meta, "{\"agentType\":\"Explore\"}").unwrap();
    let results = folder.join("5eb6a744/tool-results");
    fs::create_dir_all(&results).unwrap();
    let result = results.join("toolu_01.txt");
    fs::write(&result, "a long tool result").unwrap();
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| {
        [&agent, &meta, &result].iter().all(|path| holds(c, path))
    });
    append(&agent, "{\"agent\":2}\n");
    let taken = laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &agent));
    assert!(
        taken
            .iter()
            .all(|change| matches!(change, Change::Append { .. })),
        "{taken:?}"
    );

    // Renamed over, it is new whatever the copy holds, so it goes whole,
    // though it is longer than the copy, which it does not start with.
    let replaced = folder.join("replacement");
    let longer = "{\"compacted\":true,\"summary\":\"the conversation so far, in short\"}\n";
    assert!(longer.len() as u64 > fs::metadata(&session).unwrap().len());
    fs::write(&replaced, longer).unwrap();
    fs::rename(&replaced, &session).unwrap();
    let taken = laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));
    assert!(
        taken.iter().any(|change| matches!(
            change,
            Change::File { path, .. } if path == "5eb6a744.jsonl"
        )),
        "{taken:?}"
    );

    // Rewritten shorter in place, the copy is longer than the file, so it
    // goes whole too.
    fs::write(&session, "{\"cleared\":true}\n").unwrap();
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));

    // A transcript of a tree that is not mirrored never crosses.
    let other = sandbox.dir.join(".claude/projects/-home-someone-else");
    fs::create_dir_all(&other).unwrap();
    append(&other.join("1.jsonl"), "{}\n");
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
}

#[test]
fn a_copy_of_another_length_is_sent_the_bytes_it_lacks_and_a_large_one_goes_in_pieces() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-lengths");
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    let session = folder.join("s.jsonl");
    append(&session, "{\"n\":1}\n{\"n\":2}\n");
    let mut copies = Copies::default();
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));
    laptop.settle(&mut copies);

    // The copy lost its last line, as a laptop whose disk was restored: the
    // append is refused, and the bytes it lacks follow from the length it
    // has, not the whole file.
    copies.0.get_mut(&session).unwrap().truncate(8);
    append(&session, "{\"n\":3}\n");
    let taken = laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &session));
    let [
        Change::Append { offset: 16, .. },
        Change::Append {
            offset: 8, data, ..
        },
    ] = taken.as_slice()
    else {
        panic!("{taken:?}");
    };
    assert_eq!(unpack(data), b"{\"n\":2}\n{\"n\":3}\n");

    // Many MB of lines, as a long session's transcript, crossing in
    // pieces each far under a message, and whole lines in each.
    let mut noise = Vec::new();
    fs::File::open("/dev/urandom")
        .unwrap()
        .take(12 * 1024 * 1024)
        .read_to_end(&mut noise)
        .unwrap();
    let mut lines = String::new();
    for chunk in noise.chunks(1024) {
        lines.push_str(&format!("{:?}\n", chunk));
    }
    let large = folder.join("large.jsonl");
    let staged = sandbox.dir.join("large.jsonl");
    fs::write(&staged, &lines).unwrap();
    fs::rename(&staged, &large).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut pieces = 0;
    while !holds(&copies, &large) {
        let left = deadline.saturating_duration_since(Instant::now());
        let (id, at, changes) = laptop.folder_batch(left);
        let size: usize = changes
            .iter()
            .map(|change| match change {
                Change::File { data, .. } | Change::Append { data, .. } => data.len(),
                _ => 0,
            })
            .sum();
        assert!(size < MAX_MESSAGE, "{size}");
        for change in &changes {
            if let Change::File { data, .. } | Change::Append { data, .. } = change
                && changed(change) == "large.jsonl"
            {
                pieces += 1;
                assert!(unpack(data).ends_with(b"\n"));
            }
        }
        let lengths = copies.apply(&at, &changes);
        laptop.ack(
            id,
            Ack {
                lengths,
                ..Ack::default()
            },
        );
    }
    assert!(pieces > 1, "{pieces}");
}

#[test]
fn a_laptops_first_copy_of_a_folder_carries_the_last_weeks_files_and_older_ones_once_they_change() {
    let sandbox = server("mirror-first-copy");
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    let (recent, old) = (folder.join("recent.jsonl"), folder.join("old.jsonl"));
    append(&recent, "{\"recent\":true}\n");
    append(&old, "{\"old\":true}\n");
    let touched = Command::new("touch")
        .args(["-d", "8 days ago"])
        .arg(&old)
        .status()
        .unwrap();
    assert!(touched.success());

    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let mut copies = Copies::default();
    // The hub knows nothing of what the laptop holds, so it asks first,
    // with an empty append at the file's length.
    let (id, _, changes) = laptop.folder_batch(Duration::from_secs(5));
    let [Change::Append { path, offset, data }] = changes.as_slice() else {
        panic!("{changes:?}");
    };
    assert_eq!(
        (path.as_str(), *offset),
        ("recent.jsonl", fs::metadata(&recent).unwrap().len())
    );
    assert_eq!(unpack(data), b"");
    let lengths = copies.apply(&folder, &changes);
    laptop.ack(
        id,
        Ack {
            lengths,
            ..Ack::default()
        },
    );
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &recent));
    assert!(copies.get(&old).is_none());
    assert!(laptop.hears_nothing(Duration::from_secs(1)));

    // Resumed, the old session crosses.
    append(&old, "{\"resumed\":true}\n");
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| holds(c, &old));
}

#[test]
fn a_keel_run_crosses_and_moves_into_the_archive_on_the_laptop_when_it_stops() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-keel");
    let run = run_folder(&sandbox, &one);
    let mut copies = Copies::default();

    // A run's folder, with a temporary file a keel that stopped part way
    // through a write left behind, which its listing passes over.
    fs::create_dir_all(&run).unwrap();
    fs::write(run.join(".status.Lf02Xq"), "{\"state\":").unwrap();
    let decisions = run.join("decisions.tsv");
    append(&decisions, "when\tstep 1\n");
    let mut taken = laptop.take_until(&mut copies, Duration::from_secs(2), &|c| {
        holds(c, &decisions)
    });
    taken.extend(laptop.settle(&mut copies));

    // Watched now: keel writes status.json beside it and renames it over
    // the old one, and the temporary file it writes is passed over too.
    let status = run.join("status.json");
    let write_status = |state: &str| {
        let temp = run.join(".status.Xa81Qz");
        fs::write(&temp, format!("{{\"state\":\"{state}\"}}")).unwrap();
        fs::rename(&temp, &status).unwrap();
    };
    for (state, step) in [("active", "step 2"), ("paused", "step 3")] {
        write_status(state);
        append(&decisions, &format!("when\t{step}\n"));
        taken.extend(
            laptop.take_until(&mut copies, Duration::from_secs(2), &|c| {
                holds(c, &status) && holds(c, &decisions)
            }),
        );
    }
    taken.retain(|change| changed(change).starts_with(".status."));
    assert_eq!(taken, [], "keel's temporary file crossed");

    // Stopped: the run moves into the archive.
    let ended = archive(&sandbox, &one).join("2026-12-14T22:00:48Z");
    fs::create_dir_all(ended.parent().unwrap()).unwrap();
    fs::rename(&run, &ended).unwrap();
    laptop.take_until(&mut copies, Duration::from_secs(3), &|c| {
        c.get(&status).is_none()
            && c.get(&decisions).is_none()
            && holds(c, &ended.join("status.json"))
            && holds(c, &ended.join("decisions.tsv"))
    });
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(!status.contains("may be missing"), "{status}");
}

#[test]
fn a_folder_batch_the_laptop_could_not_write_marks_its_tree_in_mirror_status() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-folder-failed");
    let run = run_folder(&sandbox, &one);
    fs::create_dir_all(&run).unwrap();
    fs::write(run.join("status.json"), "{}").unwrap();
    let (id, _, _) = laptop.folder_batch(Duration::from_secs(2));
    laptop.ack(
        id,
        Ack {
            error: Some("the disk is full".into()),
            ..Ack::default()
        },
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut status = String::new();
    while !status.contains("may be missing from the laptop") {
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(100));
        status = stdout(&sandbox.run(&["mirror", "status"]));
    }
}

#[test]
fn a_laptop_has_at_most_two_mirror_batches_on_their_way_across_its_trees_and_folders() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-in-flight");
    // Three senders at once: the tree's files and two of its folders.
    fs::write(one.join("notes"), "notes\n").unwrap();
    for folder in [transcripts(&sandbox, &one), run_folder(&sandbox, &one)] {
        fs::create_dir_all(&folder).unwrap();
        append(&folder.join("log.jsonl"), "{}\n");
    }
    let mut waiting = Vec::new();
    while let Some((id, _)) = laptop.recv(Duration::from_secs(2)) {
        waiting.push(id);
    }
    assert_eq!(waiting.len(), 2, "{waiting:?}");
    // Each answered lets the next go.
    laptop.ack(waiting[0], Ack::default());
    let (id, _) = laptop.next(Duration::from_secs(2));
    laptop.ack(id, Ack::default());
    laptop.ack(waiting[1], Ack::default());
}

#[test]
fn a_servers_own_folders_follow_its_trees_in_place_of_claudes_and_keels() {
    let sandbox = server("mirror-own-folders");
    fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    sandbox.write(
        ".config/tether/mirror.toml",
        "folders = [\"~/notes/{key}\"]\n",
    );
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));

    let mut copies = Copies::default();
    let (notes, claude) = (
        sandbox.dir.join("notes").join(key(&one)),
        transcripts(&sandbox, &one),
    );
    for folder in [&notes, &claude] {
        fs::create_dir_all(folder).unwrap();
        append(&folder.join("s.jsonl"), "{}\n");
    }
    laptop.take_until(&mut copies, Duration::from_secs(2), &|c| {
        holds(c, &notes.join("s.jsonl"))
    });
    laptop.settle(&mut copies);
    assert!(copies.get(&claude.join("s.jsonl")).is_none());
}

/// What a laptop holds of a file of `bytes`, not executable.
fn held(bytes: &[u8]) -> Option<Held> {
    Some(Held {
        hash: *blake3::hash(bytes).as_bytes(),
        kind: Kind::File,
    })
}

#[test]
fn a_laptop_that_took_trees_over_is_sent_nothing_of_their_repositories_and_the_server_warns_of_them()
 {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-taken-over");
    let head = head(&sandbox, &one);
    // A repository of which nothing is taken over, which still crosses.
    let lib = sandbox.dir.join("src/lib");
    fs::create_dir_all(&lib).unwrap();
    git(&sandbox, &lib, &["init", "-q", "-b", "main"]);
    commit(&sandbox, &lib, "one");
    add_tree(
        &sandbox,
        &lib,
        &sandbox.dir.join(".treehouse/lib/1/lib"),
        Some("feature"),
    );
    // And one the laptop took over a tree of that the server no longer
    // has, which it is not told to remove.
    let gone = "/srv/gone/.git";
    let mut laptop = Laptop::start(&sandbox);
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorHello { .. }),
        "{request:?}"
    );
    laptop.ack(
        id,
        Ack {
            holding: Some(vec![
                Have {
                    source: source(&src),
                    oids: vec![head],
                },
                Have {
                    source: gone.into(),
                    oids: Vec::new(),
                },
            ]),
            writing: vec![
                Writing {
                    repo: source(&src),
                    tree: one.to_str().unwrap().into(),
                },
                Writing {
                    repo: gone.into(),
                    tree: "/srv/gone/1".into(),
                },
            ],
            ..Ack::default()
        },
    );
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    assert_eq!(update.repo.source, source(&lib));
    laptop.catches_up = false;
    laptop.caught_up();

    // A commit, a save and a transcript on the server, none of which
    // crosses, nor any catch-up of the tree.
    commit(&sandbox, &one, "two");
    fs::write(one.join("notes"), "server\n").unwrap();
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    append(&folder.join("s.jsonl"), "{}\n");
    if let Some((_, request)) = laptop.recv(Duration::from_secs(3)) {
        panic!("the hub sent a laptop in charge {request:?}");
    }

    wait_for_mirror_status(&sandbox, &|status| {
        status.contains(&format!(
            "{}: on feature at {}, taken over by the laptop; work in it on this server blocks handing it back",
            one.display(),
            &self::head(&sandbox, &one)[..10]
        ))
    });
    let status = stdout(&sandbox.run(&["status"]));
    for tree in [one.to_str().unwrap(), "/srv/gone/1"] {
        assert!(
            status.contains(&format!(
                "mac has taken over {tree}; work in it on this server blocks handing it back"
            )),
            "{status}"
        );
    }
}

#[test]
fn a_laptop_that_takes_a_tree_over_while_joined_is_sent_nothing_of_it_from_then() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-taken-over-joined");
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    laptop.catches_up = false;
    laptop.caught_up();

    let request = Request::MirrorWriting {
        writing: vec![Writing {
            repo: source(&src),
            tree: one.to_str().unwrap().into(),
        }],
    };
    let frame = wire::frame_on(wire::BULK, &Message::Request { id: 1, request });
    laptop.to_relay.write_all(&frame).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let warning = format!(
        "mac has taken over {}; work in it on this server blocks handing it back",
        one.display()
    );
    loop {
        let status = stdout(&sandbox.run(&["status"]));
        if status.contains(&warning) {
            break;
        }
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(100));
    }

    commit(&sandbox, &one, "two");
    fs::write(one.join("notes"), "server\n").unwrap();
    if let Some((_, request)) = laptop.recv(Duration::from_secs(3)) {
        panic!("the hub sent a laptop in charge {request:?}");
    }
}

/// A fake laptop that took over the tree at `one`, a tree of `src`, joined
/// to the hub with a copy of the repository that holds nothing, so the
/// hub sends it nothing until it hands the tree back.
fn taken_over(sandbox: &Sandbox, src: &Path, one: &Path) -> Laptop {
    let mut laptop = Laptop::start(sandbox);
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorHello { .. }),
        "{request:?}"
    );
    laptop.ack(
        id,
        Ack {
            holding: Some(vec![Have {
                source: source(src),
                oids: Vec::new(),
            }]),
            writing: vec![Writing {
                repo: source(src),
                tree: one.to_str().unwrap().into(),
            }],
            ..Ack::default()
        },
    );
    // The hub takes the laptop on just after its answer; saying again
    // what it writes, which changes nothing, shows when it has.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ack = laptop.ask(Request::MirrorWriting {
            writing: vec![Writing {
                repo: source(src),
                tree: one.to_str().unwrap().into(),
            }],
        });
        if ack.error.is_none() {
            break laptop;
        }
        assert!(Instant::now() < deadline, "{ack:?}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Each file in `folder`, with its length and the hash of all of it.
fn holding(folder: &Path) -> Holding {
    let mut files: Vec<Kept> = fs::read_dir(folder)
        .unwrap()
        .flatten()
        .map(|entry| {
            let bytes = fs::read(entry.path()).unwrap();
            Kept {
                path: entry.file_name().to_str().unwrap().into(),
                len: bytes.len() as u64,
                hash: *blake3::hash(&bytes).as_bytes(),
            }
        })
        .collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Holding {
        folder: folder.to_str().unwrap().into(),
        files,
    }
}

/// `held` with each folder's files in order of their paths, as the hub
/// lists them in no order of its own.
fn sorted(mut held: Vec<Holding>) -> Vec<Holding> {
    for holding in &mut held {
        holding.files.sort_by(|a, b| a.path.cmp(&b.path));
    }
    held
}

/// How the tree at `tree` stands on this machine, as a takeover records it
/// and handing it back sends it, its transcripts its only folder.
fn since(sandbox: &Sandbox, tree: &Path, at: u64) -> Since {
    let head = head(sandbox, tree);
    let files = working_tree(sandbox, tree);
    let out = Command::new("git")
        .arg("-C")
        .arg(tree)
        .args(["diff-tree", "-r", "-z", "--no-renames", &head, &files])
        .output()
        .unwrap();
    let fields: Vec<&[u8]> = out.stdout.split(|&b| b == 0).collect();
    let outside = fields
        .chunks(2)
        .filter(|pair| pair.len() == 2)
        .map(|pair| {
            let head = String::from_utf8_lossy(pair[0]);
            let parts: Vec<&str> = head.trim_start_matches(':').split(' ').collect();
            Entry {
                path: String::from_utf8_lossy(pair[1]).into_owned(),
                mode: u32::from_str_radix(parts[1], 8).unwrap(),
                oid: (parts[4] != "D").then(|| parts[3].to_owned()),
            }
        })
        .collect();
    let folder = transcripts(sandbox, tree);
    Since {
        tree: tree.to_str().unwrap().into(),
        head,
        branch: Some(git(sandbox, tree, &["branch", "--show-current"])),
        files,
        outside,
        folders: if folder.is_dir() {
            vec![holding(&folder)]
        } else {
            Vec::new()
        },
        since: at,
    }
}

impl Laptop {
    /// Asks the hub how the trees `since` names stand.
    fn compare(&mut self, src: &Path, branches: Vec<Ref>, since: Vec<Since>) -> Compared {
        let ack = self.ask(Request::MirrorCompare {
            repo: source(src),
            made: Vec::new(),
            branches,
            trees: since,
        });
        assert_eq!(ack.error, None, "{ack:?}");
        ack.handback.unwrap().compared.unwrap()
    }

    /// Asks the hub which of the worktree paths `made` it lacks, and
    /// whether each is free there.
    fn compare_made(&mut self, src: &Path, made: &[&Path]) -> Vec<Place> {
        let ack = self.ask(Request::MirrorCompare {
            repo: source(src),
            branches: Vec::new(),
            trees: Vec::new(),
            made: made
                .iter()
                .map(|path| path.to_str().unwrap().into())
                .collect(),
        });
        assert_eq!(ack.error, None, "{ack:?}");
        ack.handback.unwrap().compared.unwrap().made
    }

    /// Spools `bundle` on the server in two pieces, as a laptop handing
    /// commits back does.
    fn spool(&mut self, src: &Path, bundle: &[u8]) {
        let half = bundle.len() / 2;
        for (offset, piece) in [(0, &bundle[..half]), (half, &bundle[half..])] {
            let ack = self.ask(Request::MirrorPiece {
                repo: source(src),
                offset: offset as u64,
                data: piece.to_vec(),
            });
            assert_eq!(ack.error, None, "{ack:?}");
        }
    }
}

/// A commit on `branch` of a clone of `src`, as the laptop makes one while
/// it is the writer, adding `notes`; returns it and a bundle of it alone.
fn laptop_commit(sandbox: &Sandbox, src: &Path, branch: &str) -> (String, Vec<u8>) {
    let scratch = sandbox.dir.join("scratch");
    let _ = fs::remove_dir_all(&scratch);
    git(
        sandbox,
        &sandbox.dir,
        &[
            "clone",
            "-q",
            "-b",
            branch,
            src.to_str().unwrap(),
            scratch.to_str().unwrap(),
        ],
    );
    let from = head(sandbox, &scratch);
    fs::write(scratch.join("notes"), "laptop\n").unwrap();
    git(sandbox, &scratch, &["add", "notes"]);
    git(sandbox, &scratch, &["commit", "-q", "-m", "on the laptop"]);
    let to = head(sandbox, &scratch);
    let file = sandbox.dir.join("handback.bundle");
    git(
        sandbox,
        &scratch,
        &[
            "bundle",
            "create",
            "-q",
            file.to_str().unwrap(),
            branch,
            &format!("^{from}"),
        ],
    );
    (to, fs::read(&file).unwrap())
}

#[test]
fn a_tree_handed_back_lands_its_commits_files_and_transcripts_and_the_mirror_carries_on() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-handback-hub");
    // How the tree stood at the takeover: a draft not committed, and a
    // transcript.
    fs::write(one.join("draft.txt"), "draft\n").unwrap();
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s1.jsonl"), "{\"a\":1}\n").unwrap();
    let at = secs_now();
    let then = since(&sandbox, &one, at);
    assert_eq!(then.outside.len(), 1, "{:?}", then.outside);
    let mut laptop = taken_over(&sandbox, &src, &one);
    let feature = Ref {
        name: "refs/heads/feature".into(),
        oid: then.head.clone(),
    };

    // The server stands as it did, and says so.
    let compared = laptop.compare(&src, vec![feature.clone()], vec![then.clone()]);
    assert_eq!(
        compared
            .branches
            .iter()
            .find(|tip| tip.name == feature.name),
        Some(&Tip {
            name: feature.name.clone(),
            oid: then.head.clone(),
            holds: true,
            checked_out: vec![one.to_str().unwrap().into()],
        })
    );
    let stood = compared.trees[0].clone();
    assert_eq!(stood.missing, None);
    assert!(stood.busy.is_empty(), "{:?}", stood.busy);
    assert_eq!(
        (&stood.head, &stood.branch, &stood.files),
        (&then.head, &then.branch, &then.files)
    );
    assert!(stood.changed.is_empty(), "{:?}", stood.changed);
    assert_eq!(sorted(stood.folders.clone()), then.folders);

    // The laptop's work: a commit, a draft edited, a script made, README
    // removed, a line added to the transcript and a session started.
    let (moved, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: then.tree.clone(),
        changes: vec![
            Change::File {
                path: "notes".into(),
                data: pack(b"laptop\n"),
                exec: false,
            },
            Change::File {
                path: "draft.txt".into(),
                data: pack(b"draft two\n"),
                exec: false,
            },
            Change::File {
                path: "bin/run.sh".into(),
                data: pack(b"#!/bin/sh\n"),
                exec: true,
            },
            Change::Removed {
                path: "README".into(),
            },
        ],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorFolder {
        repo: source(&src),
        tree: then.tree.clone(),
        folder: folder.to_str().unwrap().into(),
        changes: vec![
            Change::Append {
                path: "s1.jsonl".into(),
                offset: 8,
                data: pack(b"{\"b\":2}\n"),
            },
            Change::File {
                path: "s2.jsonl".into(),
                data: pack(b"{\"c\":3}\n"),
                exec: false,
            },
        ],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(ack.lengths.is_empty(), "{:?}", ack.lengths);
    // Held until the return, so the tree is as it was meanwhile.
    assert!(!one.join("notes").exists());
    assert_eq!(
        fs::read_to_string(folder.join("s1.jsonl")).unwrap(),
        "{\"a\":1}\n"
    );
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        made: Vec::new(),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: feature.name.clone(),
            from: then.head.clone(),
            to: moved.clone(),
        }],
        trees: vec![Returning {
            tree: then.tree.clone(),
            head: moved.clone(),
            branch: Some("feature".into()),
            save: false,
            aside: Vec::new(),
            since: then.clone(),
            seen: stood.clone(),
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");

    // On the server as the laptop had it: on feature at the laptop's
    // commit, its index there, and its files and transcripts.
    assert_eq!(head(&sandbox, &one), moved);
    assert_eq!(head(&sandbox, &src.join("../app")), then.head);
    assert_eq!(
        git(&sandbox, &one, &["status", "--porcelain"]),
        " D README\n?? bin/\n?? draft.txt"
    );
    assert_eq!(fs::read_to_string(one.join("notes")).unwrap(), "laptop\n");
    assert!(
        fs::symlink_metadata(one.join("bin/run.sh"))
            .unwrap()
            .permissions()
            .mode()
            & 0o100
            != 0
    );
    assert_eq!(
        fs::read_to_string(folder.join("s1.jsonl")).unwrap(),
        "{\"a\":1}\n{\"b\":2}\n"
    );
    let landed = laptop.compare(&src, Vec::new(), vec![then.clone()]);
    let stood = &landed.trees[0];
    assert_eq!(stood.head, moved);
    assert_eq!(stood.files, working_tree(&sandbox, &one));
    assert_eq!(
        stood.changed,
        ["README", "bin/run.sh", "draft.txt", "notes"]
    );
    assert_eq!(sorted(stood.folders.clone()), vec![holding(&folder)]);

    // Once the laptop no longer writes it, the mirror carries on: the
    // repository, then a catch-up, then each save.
    let ack = laptop.ask(Request::MirrorWriting {
        writing: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    assert_eq!(find(&update.repo, &one).unwrap().oid, moved);
    laptop.catches_up = false;
    match laptop.next(Duration::from_secs(5)) {
        (id, Request::MirrorManifest { .. }) => {
            laptop.ack(id, manifest(moved.clone(), Vec::new()));
        }
        (_, other) => panic!("expected the catch-up, got {other:?}"),
    }
    let mut caught_up = Vec::new();
    loop {
        match laptop.next(Duration::from_secs(10)) {
            (id, Request::MirrorFiles { changes, .. }) => {
                caught_up.extend(changes.iter().map(changed).map(String::from));
                laptop.ack(id, Ack::default());
            }
            // Its transcripts' first copies, asking what it holds.
            (id, Request::MirrorFolder { .. }) => laptop.ack(id, Ack::default()),
            (id, Request::MirrorCaughtUp { .. }) => {
                laptop.ack(id, Ack::default());
                break;
            }
            (_, other) => panic!("expected the catch-up, got {other:?}"),
        }
    }
    caught_up.sort();
    assert_eq!(caught_up, ["README", "bin/run.sh", "draft.txt"]);
    fs::write(one.join("after"), "saved\n").unwrap();
    laptop.catches_up = true;
    loop {
        match laptop.next(Duration::from_secs(2)) {
            (id, Request::MirrorFiles { changes, .. }) => {
                laptop.ack(id, Ack::default());
                if changes.iter().any(|change| changed(change) == "after") {
                    break;
                }
            }
            (id, Request::MirrorFolder { .. }) => laptop.ack(id, Ack::default()),
            (_, other) => panic!("expected the save, got {other:?}"),
        }
    }
}

#[test]
fn a_tree_busy_or_changed_on_the_server_says_so_and_nothing_is_written_outside_a_tree_handed_back()
{
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-refused");
    let two = tree(&sandbox, "2");
    add_tree(&sandbox, &src, &two, Some("other"));
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s1.jsonl"), "{\"a\":1}\n").unwrap();
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);
    let returning = |tree: &Path, save: bool, aside: Vec<String>, seen: &Stood| {
        let mut since = then.clone();
        since.tree = tree.to_str().unwrap().into();
        let mut seen = seen.clone();
        seen.tree = since.tree.clone();
        Request::MirrorReturn {
            repo: source(&src),
            made: Vec::new(),
            bundle: 0,
            moves: Vec::new(),
            trees: vec![Returning {
                tree: since.tree.clone(),
                head: then.head.clone(),
                branch: Some(if tree == one { "feature" } else { "other" }.into()),
                save,
                aside,
                since,
                seen,
            }],
        }
    };
    let files = |tree: &Path, path: &str| Request::MirrorFiles {
        repo: source(&src),
        tree: tree.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: path.into(),
            data: pack(b"laptop\n"),
            exec: false,
        }],
    };

    // A process still working in the tree on the server.
    let mut sleep = Command::new("sleep")
        .arg("30")
        .current_dir(&one)
        .spawn()
        .unwrap();
    let compared = laptop.compare(&src, Vec::new(), vec![then.clone()]);
    assert_eq!(
        compared.trees[0].busy,
        [Busy {
            pid: sleep.id(),
            command: "sleep 30".into(),
        }]
    );
    let ack = laptop.ask(returning(&one, false, Vec::new(), &compared.trees[0]));
    let said = ack.error.unwrap_or_default();
    assert!(
        said.contains(&format!("process {} (sleep 30)", sleep.id())),
        "{said}"
    );
    sleep.kill().unwrap();
    sleep.wait().unwrap();

    // Changed on the server after the laptop compared: the return is
    // refused, and the server's file stays.
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    assert_eq!(seen.files, then.files);
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: then.tree.clone(),
        changes: vec![Change::File {
            path: "README".into(),
            data: pack(b"laptop\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    fs::write(one.join("README"), "server\n").unwrap();
    let ack = laptop.ask(returning(&one, false, Vec::new(), &seen));
    let said = ack.error.unwrap_or_default();
    assert!(
        said.contains("changed on the server since this laptop compared it: its files"),
        "{said}"
    );
    assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "server\n");

    // Changed on the server too: a file edited and the transcript grown.
    append(&folder.join("s1.jsonl"), "{\"server\":1}\n");
    let stood = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    assert_ne!(stood.files, then.files);
    assert_eq!(stood.changed, ["README"]);
    assert_eq!(sorted(stood.folders.clone()), vec![holding(&folder)]);

    // Nothing is held for, or written into, a tree the laptop did not
    // take over, nor outside a tree or its folders.
    for change in [
        files(&one, "../escape"),
        files(&one, ".git/config"),
        files(&two, "notes"),
        // Saving the server's version first, so it is not refused for
        // standing other than the laptop saw.
        returning(&two, true, Vec::new(), &stood),
        Request::MirrorFolder {
            repo: source(&src),
            tree: then.tree.clone(),
            folder: sandbox.dir.join(".ssh").to_str().unwrap().into(),
            changes: vec![Change::File {
                path: "authorized_keys".into(),
                data: pack(b"laptop\n"),
                exec: false,
            }],
        },
    ] {
        let ack = laptop.ask(change);
        assert!(ack.error.is_some(), "{ack:?}");
    }
    assert!(!one.join("../escape").exists());
    assert!(!sandbox.dir.join(".ssh").exists());
    assert!(!two.join("notes").exists());

    // The laptop's version wins: the server's is saved first, as a commit
    // of its files on HEAD, and its transcript copied aside, then the
    // laptop's files are written in.
    let server_files = working_tree(&sandbox, &one);
    let ack = laptop.ask(files(&one, "notes"));
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!one.join("notes").exists());
    let ack = laptop.ask(returning(
        &one,
        true,
        vec![folder.join("s1.jsonl").to_str().unwrap().into()],
        &stood,
    ));
    assert_eq!(ack.error, None, "{ack:?}");
    let saved = &ack.handback.unwrap().handed[0];
    let kept = saved.saved[0]
        .split_whitespace()
        .find(|word| word.starts_with("refs/tether/kept/"))
        .unwrap()
        .to_owned();
    assert_eq!(
        git(&sandbox, &one, &["rev-parse", &format!("{kept}^{{tree}}")]),
        server_files
    );
    assert_eq!(
        git(&sandbox, &one, &["rev-parse", &format!("{kept}^")]),
        then.head
    );
    let aside = sandbox
        .dir
        .join(".local/state/tether/kept")
        .join(kept.trim_start_matches("refs/tether/kept/"))
        .join(".claude/projects")
        .join(key(&one))
        .join("s1.jsonl");
    assert_eq!(
        fs::read_to_string(&aside).unwrap(),
        "{\"a\":1}\n{\"server\":1}\n",
        "{saved:?}"
    );
    assert!(
        saved.saved[1].contains(".local/state/tether/kept/"),
        "{saved:?}"
    );
    assert_eq!(fs::read_to_string(one.join("notes")).unwrap(), "laptop\n");
}

#[test]
fn another_laptop_gets_nothing_of_a_tree_while_it_is_handed_back_then_its_landed_commit() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-handback-other-laptop");
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s1.jsonl"), "{\"a\":1}\n").unwrap();
    // A laptop that only mirrors, in step with the server.
    let mut other = Laptop::start(&sandbox);
    other.hello(&sandbox, Some(Vec::new()));
    other.update(&sandbox, &copy, Duration::from_secs(5));
    other.catches_up = false;
    loop {
        match other.next(Duration::from_secs(5)) {
            (id, Request::MirrorManifest { tree, .. }) => {
                other.ack(id, manifest(git_head(Path::new(&tree)), Vec::new()));
            }
            (id, Request::MirrorFolder { .. }) => other.ack(id, Ack::default()),
            (id, Request::MirrorCaughtUp { .. }) => {
                other.ack(id, Ack::default());
                break;
            }
            (_, request) => panic!("expected the first catch-up, got {request:?}"),
        }
    }
    other.catches_up = true;
    // And one that took the tree over and hands it back.
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    let (moved, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: then.tree.clone(),
        changes: vec![Change::File {
            path: "notes".into(),
            data: pack(b"laptop\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorFolder {
        repo: source(&src),
        tree: then.tree.clone(),
        folder: folder.to_str().unwrap().into(),
        changes: vec![Change::Append {
            path: "s1.jsonl".into(),
            offset: 8,
            data: pack(b"{\"b\":2}\n"),
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        made: Vec::new(),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: "refs/heads/feature".into(),
            from: then.head.clone(),
            to: moved.clone(),
        }],
        trees: vec![Returning {
            tree: then.tree.clone(),
            head: moved.clone(),
            branch: Some("feature".into()),
            save: false,
            aside: Vec::new(),
            since: then.clone(),
            seen,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");

    // Until the laptop says it is done, the other laptop gets the
    // repository once, at the landed commit, and none of the files the
    // handback wrote, which the hub does not watch for meanwhile; long
    // enough for a save to have crossed.
    let mut updates = Vec::new();
    let mut pieces = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    while let Some((id, request)) = other.recv(deadline.saturating_duration_since(Instant::now())) {
        match request {
            Request::MirrorPiece { data, .. } => {
                pieces.extend(data);
                other.ack(id, Ack::default());
            }
            Request::Mirror { repo, .. } => {
                let update = Update {
                    id,
                    repo,
                    bundle: std::mem::take(&mut pieces),
                    pieces: Vec::new(),
                };
                other.answer(&sandbox, &copy, &update);
                updates.push(find(&update.repo, &one).unwrap().oid.clone());
            }
            request => panic!("the other laptop got {request:?} while the tree was handed back"),
        }
    }
    assert_eq!(updates, std::slice::from_ref(&moved));

    // Once it is, the other laptop catches the tree up.
    let ack = laptop.ask(Request::MirrorWriting {
        writing: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    other.catches_up = false;
    match other.next(Duration::from_secs(5)) {
        (id, Request::MirrorManifest { tree, .. }) => {
            assert_eq!(Path::new(&tree), one);
            other.ack(id, manifest(moved.clone(), Vec::new()));
        }
        (_, request) => panic!("expected the catch-up, got {request:?}"),
    }
    let mut caught_up = Vec::new();
    loop {
        match other.next(Duration::from_secs(10)) {
            (id, Request::MirrorFiles { changes, .. }) => {
                caught_up.extend(changes.iter().map(changed).map(String::from));
                other.ack(id, Ack::default());
            }
            (id, Request::MirrorFolder { .. }) => other.ack(id, Ack::default()),
            (id, Request::MirrorCaughtUp { .. }) => {
                other.ack(id, Ack::default());
                break;
            }
            (_, request) => panic!("expected the catch-up, got {request:?}"),
        }
    }
    assert!(caught_up.is_empty(), "{caught_up:?}");
}

#[test]
fn a_handback_naming_an_option_or_a_second_ref_line_is_refused_before_git_reads_it() {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-injection");
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);

    // A HEAD that git would read as an option writing an index anywhere.
    let written = sandbox.dir.join("written-by-git");
    let mut odd = then.clone();
    odd.head = format!("--index-output={}", written.display());
    odd.files = "e".repeat(40);
    let ack = laptop.ask(Request::MirrorCompare {
        repo: source(&src),
        made: Vec::new(),
        branches: Vec::new(),
        trees: vec![odd],
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("is not a git object id"),
        "{ack:?}"
    );
    assert!(!written.exists());

    // A branch name carrying a second line for `update-ref --stdin`, which
    // would move main, checked out elsewhere and not handed back.
    let main = head(&sandbox, &src);
    let (to, bundle) = laptop_commit(&sandbox, &src, "main");
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        made: Vec::new(),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: format!("refs/heads/evil {to}\nupdate refs/heads/main"),
            from: main.clone(),
            to: to.clone(),
        }],
        trees: vec![Returning {
            tree: then.tree.clone(),
            head: then.head.clone(),
            branch: Some("feature".into()),
            save: false,
            aside: Vec::new(),
            since: then.clone(),
            seen,
        }],
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("is not a branch name"),
        "{ack:?}"
    );
    assert_eq!(git(&sandbox, &src, &["rev-parse", "refs/heads/main"]), main);
    assert_eq!(
        git(
            &sandbox,
            &src,
            &["for-each-ref", "--format=%(refname)", "refs/heads/evil*"]
        ),
        ""
    );
}

#[test]
fn a_tree_whose_branch_is_elsewhere_or_checked_out_in_another_tree_stays_exactly_as_it_was() {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-target");
    let other = git(
        &sandbox,
        &src,
        &["commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", "spare"],
    );
    git(&sandbox, &src, &["branch", "spare", &other]);
    fs::write(one.join("draft"), "server\n").unwrap();
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    let status = git(&sandbox, &one, &["status", "--porcelain", "--branch"]);

    // Onto spare, at the commit feature is at, which spare is not.
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        made: Vec::new(),
        bundle: 0,
        moves: Vec::new(),
        trees: vec![Returning {
            tree: then.tree.clone(),
            head: then.head.clone(),
            branch: Some("spare".into()),
            save: false,
            aside: Vec::new(),
            since: then.clone(),
            seen,
        }],
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("would be on spare at"),
        "{ack:?}"
    );
    assert_eq!(
        git(&sandbox, &one, &["branch", "--show-current"]),
        "feature"
    );
    assert_eq!(head(&sandbox, &one), then.head);
    assert_eq!(
        git(&sandbox, &one, &["status", "--porcelain", "--branch"]),
        status
    );

    // main is checked out in the repository's own tree, which is not
    // handed back: neither moved under it, nor checked out a second time.
    let main = head(&sandbox, &src);
    let (to, bundle) = laptop_commit(&sandbox, &src, "main");
    let elsewhere = format!(
        "main is checked out at {} on the server, which is not handed back",
        src.display()
    );
    for (moves, branch) in [
        (
            vec![Move {
                name: "refs/heads/main".into(),
                from: main.clone(),
                to: to.clone(),
            }],
            "feature",
        ),
        (Vec::new(), "main"),
    ] {
        let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
        let len = if moves.is_empty() {
            0
        } else {
            laptop.spool(&src, &bundle);
            bundle.len() as u64
        };
        let ack = laptop.ask(Request::MirrorReturn {
            repo: source(&src),
            made: Vec::new(),
            bundle: len,
            moves,
            trees: vec![Returning {
                tree: then.tree.clone(),
                head: then.head.clone(),
                branch: Some(branch.into()),
                save: false,
                aside: Vec::new(),
                since: then.clone(),
                seen,
            }],
        });
        assert!(
            ack.error
                .as_deref()
                .unwrap_or_default()
                .contains(&elsewhere),
            "{ack:?}"
        );
        assert_eq!(git(&sandbox, &src, &["rev-parse", "refs/heads/main"]), main);
        assert_eq!(
            git(&sandbox, &one, &["branch", "--show-current"]),
            "feature"
        );
        assert_eq!(
            git(&sandbox, &one, &["status", "--porcelain", "--branch"]),
            status
        );
    }
}

#[test]
fn a_handback_cut_off_before_its_return_leaves_the_server_as_it_was_and_runs_again_clean() {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-resume");
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);
    let write = |path: &str| Request::MirrorFiles {
        repo: source(&src),
        tree: then.tree.clone(),
        changes: vec![Change::File {
            path: path.into(),
            data: pack(b"laptop\n"),
            exec: false,
        }],
    };

    // The first attempt sends a file and stops before its return.
    laptop.compare(&src, Vec::new(), vec![then.clone()]);
    let ack = laptop.ask(write("first"));
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!one.join("first").exists());

    // Run again, the server stands as at the takeover, so nothing is in
    // conflict, and only what this attempt sends lands.
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    assert_eq!(
        (&seen.head, &seen.files, &seen.changed),
        (&then.head, &then.files, &Vec::new())
    );
    let ack = laptop.ask(write("second"));
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        made: Vec::new(),
        bundle: 0,
        moves: Vec::new(),
        trees: vec![Returning {
            tree: then.tree.clone(),
            head: then.head.clone(),
            branch: Some("feature".into()),
            save: false,
            aside: Vec::new(),
            since: then.clone(),
            seen,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(fs::read_to_string(one.join("second")).unwrap(), "laptop\n");
    assert!(!one.join("first").exists());
}

#[test]
fn a_tree_and_branch_made_on_the_laptop_are_made_on_the_server_with_their_files_and_transcripts() {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-handback-made-hub");
    let mut laptop = taken_over(&sandbox, &src, &one);
    // Made on the laptop in a pool the server has no folder for yet.
    let two = tree(&sandbox, "2");
    let path: String = two.to_str().unwrap().into();

    // Of every worktree the laptop names, the server names only the one it
    // lacks, and says it is free.
    let places = laptop.compare_made(&src, &[&one, &two]);
    assert_eq!(
        places,
        [Place {
            tree: path.clone(),
            taken: None,
        }]
    );

    // A branch made on the laptop with a commit, a draft not committed and
    // a transcript, all held until the return.
    let (made, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: path.clone(),
        changes: vec![Change::File {
            path: "draft.txt".into(),
            data: pack(b"draft\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let folder = transcripts(&sandbox, &two);
    let ack = laptop.ask(Request::MirrorFolder {
        repo: source(&src),
        tree: path.clone(),
        folder: folder.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "s1.jsonl".into(),
            data: pack(b"{\"a\":1}\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!two.exists());
    assert!(!folder.exists());
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: "refs/heads/made-here".into(),
            from: "0".repeat(40),
            to: made.clone(),
        }],
        trees: Vec::new(),
        made: vec![Made {
            tree: path.clone(),
            head: made.clone(),
            branch: Some("made-here".into()),
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");

    // On the server as the laptop had it: a worktree of the repository on
    // the branch made, at the laptop's commit, with its draft and
    // transcript; feature, which the commit was made from, did not move.
    assert_eq!(
        git(&sandbox, &two, &["branch", "--show-current"]),
        "made-here"
    );
    assert_eq!(head(&sandbox, &two), made);
    assert_eq!(
        git(&sandbox, &src, &["rev-parse", "refs/heads/made-here"]),
        made
    );
    assert_ne!(
        git(&sandbox, &src, &["rev-parse", "refs/heads/feature"]),
        made
    );
    assert_eq!(
        git(&sandbox, &two, &["status", "--porcelain"]),
        "?? draft.txt"
    );
    assert_eq!(
        fs::read_to_string(folder.join("s1.jsonl")).unwrap(),
        "{\"a\":1}\n"
    );
    // The server compares it as any tree the laptop writes.
    let now = since(&sandbox, &two, secs_now());
    let stood = &laptop.compare(&src, Vec::new(), vec![now.clone()]).trees[0];
    assert_eq!(stood.missing, None);
    assert_eq!(
        (&stood.head, &stood.branch, &stood.files),
        (&now.head, &now.branch, &now.files)
    );
    assert_eq!(sorted(stood.folders.clone()), now.folders);

    // Once the laptop no longer writes it, the mirror sends the repository
    // with the tree in it.
    let ack = laptop.ask(Request::MirrorWriting {
        writing: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let sent = find(&update.repo, &two).unwrap();
    assert_eq!(
        (sent.branch.as_deref(), sent.oid.as_str()),
        (Some("made-here"), made.as_str())
    );
}

#[test]
fn a_detached_tree_made_on_the_laptop_is_made_in_an_empty_folder_or_where_a_worktree_folder_was_deleted()
 {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-made-detached");
    // An empty folder at one path, and at another a worktree of the
    // repository, not locked, whose folder was deleted.
    let empty = tree(&sandbox, "2");
    fs::create_dir_all(&empty).unwrap();
    let gone = tree(&sandbox, "3");
    add_tree(&sandbox, &src, &gone, None);
    fs::remove_dir_all(&gone).unwrap();
    let mut laptop = taken_over(&sandbox, &src, &one);
    let places = laptop.compare_made(&src, &[&empty, &gone]);
    assert_eq!(
        places,
        [&empty, &gone].map(|path| Place {
            tree: path.to_str().unwrap().into(),
            taken: None,
        })
    );

    let (made, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: Vec::new(),
        trees: Vec::new(),
        made: [&empty, &gone]
            .iter()
            .map(|path| Made {
                tree: path.to_str().unwrap().into(),
                head: made.clone(),
                branch: None,
            })
            .collect(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    for path in [&empty, &gone] {
        assert_eq!(git(&sandbox, path, &["branch", "--show-current"]), "");
        assert_eq!(head(&sandbox, path), made);
        assert_eq!(git(&sandbox, path, &["status", "--porcelain"]), "");
    }
}

#[test]
fn a_tree_taken_over_that_the_server_removed_is_named_free_and_made_there_again_with_its_files() {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-made-again-hub");
    // A second tree keeps the repository under the roots once the first
    // goes.
    let two = tree(&sandbox, "2");
    add_tree(&sandbox, &src, &two, None);
    let feature = head(&sandbox, &one);
    let mut laptop = taken_over(&sandbox, &src, &one);
    let path: String = one.to_str().unwrap().into();

    // Removed on the server while the laptop writes it: once the hub sees
    // it gone, a compare names it as a path the server lacks, and free.
    git(&sandbox, &src, &["worktree", "remove", "--force", &path]);
    let deadline = Instant::now() + Duration::from_secs(5);
    let places = loop {
        let places = laptop.compare_made(&src, &[&one]);
        if !places.is_empty() || Instant::now() > deadline {
            break places;
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        places,
        [Place {
            tree: path.clone(),
            taken: None,
        }]
    );

    // Its return makes it again on its branch, with its draft.
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: path.clone(),
        changes: vec![Change::File {
            path: "draft.txt".into(),
            data: pack(b"draft\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: 0,
        moves: Vec::new(),
        trees: Vec::new(),
        made: vec![Made {
            tree: path.clone(),
            head: feature.clone(),
            branch: Some("feature".into()),
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(
        git(&sandbox, &one, &["branch", "--show-current"]),
        "feature"
    );
    assert_eq!(head(&sandbox, &one), feature);
    assert_eq!(
        git(&sandbox, &one, &["status", "--porcelain"]),
        "?? draft.txt"
    );
}

#[test]
fn a_tree_left_with_the_laptop_by_a_busy_server_is_handed_back_once_freed_with_the_tree_that_landed_not_made_again()
 {
    let (sandbox, src, one, copy) = server_with_a_tree("mirror-handback-partial");
    let two = tree(&sandbox, "2");
    add_tree(&sandbox, &src, &two, Some("other"));
    let both = |trees: &[&Path]| -> Vec<Writing> {
        trees
            .iter()
            .map(|tree| Writing {
                repo: source(&src),
                tree: tree.to_str().unwrap().into(),
            })
            .collect()
    };
    let then = [
        since(&sandbox, &one, secs_now()),
        since(&sandbox, &two, secs_now()),
    ];
    let mut laptop = taken_over(&sandbox, &src, &one);
    let ack = laptop.ask(Request::MirrorWriting {
        writing: both(&[&one, &two]),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let returning = |since: &Since, seen: &Stood| Returning {
        tree: since.tree.clone(),
        head: since.head.clone(),
        branch: since.branch.clone(),
        save: false,
        aside: Vec::new(),
        since: since.clone(),
        seen: seen.clone(),
    };

    // A process works in the second tree, so only the first is handed
    // back, and the laptop goes on writing the second.
    let mut work = Command::new("sleep")
        .arg("60")
        .current_dir(&two)
        .spawn()
        .unwrap();
    let seen = laptop.compare(&src, Vec::new(), then.to_vec()).trees;
    assert!(seen[0].busy.is_empty(), "{:?}", seen[0]);
    assert!(!seen[1].busy.is_empty(), "{:?}", seen[1]);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: 0,
        moves: Vec::new(),
        trees: vec![returning(&then[0], &seen[0])],
        made: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorWriting {
        writing: both(&[&two]),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    work.kill().unwrap();
    work.wait().unwrap();

    // Once it is free, the next handback names neither copy worktree as
    // made on the laptop, the one that landed included, so nothing holds
    // the repository back and the second lands too.
    let ack = laptop.ask(Request::MirrorCompare {
        repo: source(&src),
        branches: Vec::new(),
        trees: vec![then[1].clone()],
        made: vec![one.to_str().unwrap().into(), two.to_str().unwrap().into()],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let compared = ack.handback.unwrap().compared.unwrap();
    assert_eq!(compared.made, Vec::<Place>::new());
    assert!(compared.trees[0].busy.is_empty(), "{:?}", compared.trees[0]);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: 0,
        moves: Vec::new(),
        trees: vec![returning(&then[1], &compared.trees[0])],
        made: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorWriting {
        writing: Vec::new(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let update = laptop.update(&sandbox, &copy, Duration::from_secs(5));
    assert!(find(&update.repo, &one).is_some());
    assert!(find(&update.repo, &two).is_some());
}

#[test]
fn a_tree_made_on_a_branch_checked_out_on_the_server_is_refused_and_a_failed_return_puts_a_tree_on_a_made_branch_back()
 {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-made-branch");
    let feature = head(&sandbox, &one);
    git(&sandbox, &src, &["branch", "spare", &feature]);
    let then = since(&sandbox, &one, secs_now());
    let mut laptop = taken_over(&sandbox, &src, &one);
    let returning = |seen: Stood, head: &str, branch: &str| Returning {
        tree: then.tree.clone(),
        head: head.into(),
        branch: Some(branch.into()),
        save: false,
        aside: Vec::new(),
        since: then.clone(),
        seen,
    };

    // A tree made on feature while the tree handed back leaves it is
    // refused before anything changes, as feature is checked out there.
    let two = tree(&sandbox, "2");
    laptop.compare_made(&src, &[&two]);
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: 0,
        moves: Vec::new(),
        trees: vec![returning(seen, &feature, "spare")],
        made: vec![Made {
            tree: two.to_str().unwrap().into(),
            head: feature.clone(),
            branch: Some("feature".into()),
        }],
    });
    assert!(
        ack.error.as_deref().unwrap_or_default().contains(&format!(
            "feature, which {} would be made on, is checked out at {} on the server",
            two.display(),
            one.display()
        )),
        "{ack:?}"
    );
    assert!(!two.parent().unwrap().exists());
    assert_eq!(
        git(&sandbox, &one, &["symbolic-ref", "HEAD"]),
        "refs/heads/feature"
    );

    // The tree handed back onto a branch made on the laptop, whose index
    // cannot be written, is put back on feature before that branch goes,
    // so its HEAD never names a branch that is not there.
    let (made, bundle) = laptop_commit(&sandbox, &src, "feature");
    let seen = laptop.compare(&src, Vec::new(), vec![then.clone()]).trees[0].clone();
    laptop.spool(&src, &bundle);
    let lock =
        PathBuf::from(git(&sandbox, &one, &["rev-parse", "--absolute-git-dir"])).join("index.lock");
    fs::write(&lock, "").unwrap();
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: "refs/heads/made-here".into(),
            from: "0".repeat(40),
            to: made.clone(),
        }],
        trees: vec![returning(seen, &made, "made-here")],
        made: Vec::new(),
    });
    fs::remove_file(&lock).unwrap();
    assert!(ack.error.is_some(), "{ack:?}");
    assert_eq!(
        git(
            &sandbox,
            &src,
            &[
                "for-each-ref",
                "--format=%(refname)",
                "refs/heads/made-here"
            ]
        ),
        ""
    );
    assert_eq!(
        git(&sandbox, &one, &["symbolic-ref", "HEAD"]),
        "refs/heads/feature"
    );
    assert_eq!(head(&sandbox, &one), feature);
    assert_eq!(git(&sandbox, &one, &["status", "--porcelain"]), "");
}

#[test]
fn a_path_taken_on_the_server_is_named_and_a_return_that_fails_leaves_no_tree_or_branch_made() {
    let (sandbox, src, one, _) = server_with_a_tree("mirror-handback-made-refused");
    let mut laptop = taken_over(&sandbox, &src, &one);
    // A folder with files in it, a path outside the roots, one below a
    // link, and another repository's worktree.
    let full = tree(&sandbox, "3");
    fs::create_dir_all(&full).unwrap();
    fs::write(full.join("keep"), "mine\n").unwrap();
    let outside = sandbox.dir.join("elsewhere/app");
    let target = sandbox.dir.join("target");
    fs::create_dir_all(&target).unwrap();
    let link = tree(&sandbox, "4");
    std::os::unix::fs::symlink(&target, link.parent().unwrap()).unwrap();
    let other = sandbox.dir.join("src/other");
    fs::create_dir_all(&other).unwrap();
    git(&sandbox, &other, &["init", "-q", "-b", "main"]);
    commit(&sandbox, &other, "one");
    let elsewhere = tree(&sandbox, "5");
    add_tree(&sandbox, &other, &elsewhere, Some("x"));
    // Below a tree of the server's and inside another repository's
    // checkout, where git would make a tree inside another; a root; and
    // this repository's worktree whose folder was emptied.
    let inside = one.join("inner/app");
    let nested = elsewhere.join("inner");
    let root = sandbox.dir.join(".treehouse");
    let emptied = tree(&sandbox, "7");
    add_tree(&sandbox, &src, &emptied, None);
    fs::remove_dir_all(&emptied).unwrap();
    fs::create_dir(&emptied).unwrap();
    // This repository's worktree, locked, whose folder was deleted, which
    // git will not make a tree in place of; and a path inside a `.git`.
    let locked = tree(&sandbox, "8");
    add_tree(&sandbox, &src, &locked, None);
    git(
        &sandbox,
        &src,
        &["worktree", "lock", locked.to_str().unwrap()],
    );
    fs::remove_dir_all(&locked).unwrap();
    let dot_git = sandbox.dir.join(".treehouse/app/9/.git/app");
    let places = laptop.compare_made(
        &src,
        &[
            &full, &outside, &link, &elsewhere, &inside, &root, &emptied, &locked, &dot_git,
        ],
    );
    let taken: Vec<&str> = places
        .iter()
        .map(|place| place.taken.as_deref().unwrap_or("free"))
        .collect();
    assert_eq!(
        taken,
        [
            "a folder with files in it is there".to_owned(),
            format!(
                "it is outside the server's mirror roots, {}",
                sandbox.dir.join(".treehouse").display()
            ),
            format!("{} above it is a link", link.parent().unwrap().display()),
            format!("a worktree of {} is there", source(&other)),
            format!(
                "{} above it is the server's tree of {}",
                one.display(),
                source(&src)
            ),
            "it is one of the server's mirror roots".to_owned(),
            "a worktree of this repository is registered there, its folder empty".to_owned(),
            "a locked worktree of this repository is registered there, with its folder gone"
                .to_owned(),
            "it is inside a .git folder".to_owned(),
        ]
    );
    // Another repository's checkout is named as the mirror last saw it: as
    // a tree of it, or by its `.git`.
    let nested_why = laptop.compare_made(&src, &[&nested])[0].taken.clone();
    let nested_why = nested_why.unwrap_or_default();
    assert!(
        nested_why.starts_with(&format!("{} above it ", elsewhere.display()))
            && nested_why.contains(&source(&other)),
        "{nested_why}"
    );
    for path in [&inside, &nested] {
        let ack = laptop.ask(Request::MirrorFiles {
            repo: source(&src),
            tree: path.to_str().unwrap().into(),
            changes: vec![Change::File {
                path: "planted".into(),
                data: pack(b"laptop\n"),
                exec: false,
            }],
        });
        assert!(
            ack.error
                .as_deref()
                .unwrap_or_default()
                .contains(&format!("{} cannot be made on the server", path.display())),
            "{ack:?}"
        );
        assert!(!path.exists());
    }
    let (spared, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: Vec::new(),
        trees: Vec::new(),
        made: vec![Made {
            tree: inside.to_str().unwrap().into(),
            head: spared,
            branch: None,
        }],
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("above it is the server's tree of"),
        "{ack:?}"
    );
    assert!(!one.join("inner").exists());
    assert!(!nested.exists());

    // Its files are refused, and nothing is written there.
    let ack = laptop.ask(Request::MirrorFiles {
        repo: source(&src),
        tree: full.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "keep".into(),
            data: pack(b"laptop\n"),
            exec: false,
        }],
    });
    assert!(
        ack.error.as_deref().unwrap_or_default().contains(&format!(
            "{} cannot be made on the server: a folder with files in it is there",
            full.display()
        )),
        "{ack:?}"
    );
    assert_eq!(fs::read_to_string(full.join("keep")).unwrap(), "mine\n");

    // A branch made on the laptop is made only where the server has none
    // of its name, as one it made meanwhile.
    git(&sandbox, &src, &["branch", "spare"]);
    let spare = git(&sandbox, &src, &["rev-parse", "refs/heads/spare"]);
    let (made, bundle) = laptop_commit(&sandbox, &src, "feature");
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: "refs/heads/spare".into(),
            from: "0".repeat(40),
            to: made.clone(),
        }],
        trees: Vec::new(),
        made: Vec::new(),
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("the server has a branch spare too"),
        "{ack:?}"
    );
    assert_eq!(
        git(&sandbox, &src, &["rev-parse", "refs/heads/spare"]),
        spare
    );

    // A return whose last step fails, as a transcript line added to a file
    // the server lacks, takes the tree, its pool's folder and the branch
    // away again, and puts back each file it wrote in the tree's folders:
    // a run folder it made, and transcripts it wrote over, added or
    // removed in a folder the server already had for that path, a link
    // among them. A detached tree made with it in an empty folder there
    // goes too, leaving the empty folder.
    let two = tree(&sandbox, "2");
    let path: String = two.to_str().unwrap().into();
    let folder = transcripts(&sandbox, &two);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("old.jsonl"), "server\n").unwrap();
    fs::write(folder.join("gone.jsonl"), "gone\n").unwrap();
    std::os::unix::fs::symlink("old.jsonl", folder.join("link.jsonl")).unwrap();
    let empty = tree(&sandbox, "10");
    fs::create_dir_all(&empty).unwrap();
    let runs = run_folder(&sandbox, &two);
    assert!(!runs.parent().unwrap().exists());
    laptop.compare_made(&src, &[&two]);
    laptop.spool(&src, &bundle);
    let ack = laptop.ask(Request::MirrorFolder {
        repo: source(&src),
        tree: path.clone(),
        folder: runs.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "state.json".into(),
            data: pack(b"{}\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorFolder {
        repo: source(&src),
        tree: path.clone(),
        folder: folder.to_str().unwrap().into(),
        changes: vec![
            Change::File {
                path: "old.jsonl".into(),
                data: pack(b"laptop\n"),
                exec: false,
            },
            Change::File {
                path: "s0.jsonl".into(),
                data: pack(b"{\"a\":1}\n"),
                exec: false,
            },
            Change::Removed {
                path: "gone.jsonl".into(),
            },
            Change::File {
                path: "link.jsonl".into(),
                data: pack(b"laptop\n"),
                exec: false,
            },
            Change::Append {
                path: "s1.jsonl".into(),
                offset: 8,
                data: pack(b"{\"b\":2}\n"),
            },
        ],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = laptop.ask(Request::MirrorReturn {
        repo: source(&src),
        bundle: bundle.len() as u64,
        moves: vec![Move {
            name: "refs/heads/made-here".into(),
            from: "0".repeat(40),
            to: made.clone(),
        }],
        trees: Vec::new(),
        made: vec![
            Made {
                tree: empty.to_str().unwrap().into(),
                head: made.clone(),
                branch: None,
            },
            Made {
                tree: path.clone(),
                head: made.clone(),
                branch: Some("made-here".into()),
            },
        ],
    });
    assert!(
        ack.error
            .as_deref()
            .unwrap_or_default()
            .contains("not what the laptop added to"),
        "{ack:?}"
    );
    assert!(!two.parent().unwrap().exists());
    assert!(!runs.parent().unwrap().exists());
    let mut left: Vec<String> = fs::read_dir(&folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, ["gone.jsonl", "link.jsonl", "old.jsonl"]);
    assert_eq!(
        fs::read_link(folder.join("link.jsonl")).unwrap(),
        Path::new("old.jsonl")
    );
    assert_eq!(
        fs::read_to_string(folder.join("old.jsonl")).unwrap(),
        "server\n"
    );
    assert_eq!(
        fs::read_to_string(folder.join("gone.jsonl")).unwrap(),
        "gone\n"
    );
    assert_eq!(fs::read_dir(&empty).unwrap().count(), 0);
    let listed = git(&sandbox, &src, &["worktree", "list"]);
    assert!(
        !listed.contains(&path) && !listed.contains(empty.to_str().unwrap()),
        "{listed}"
    );
    assert_eq!(
        git(
            &sandbox,
            &src,
            &[
                "for-each-ref",
                "--format=%(refname)",
                "refs/heads/made-here"
            ]
        ),
        ""
    );
}

/// Waits for the hub to exit, as it does a moment after its last laptop
/// leaves, so the next laptop to join starts a new one.
fn hub_gone(sandbox: &Sandbox) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !sandbox.processes().is_empty() {
        assert!(Instant::now() < deadline, "the hub never exited");
        thread::sleep(Duration::from_millis(100));
    }
}

impl Laptop {
    /// Joins a new hub as a laptop whose copy of `src` holds `head`, takes
    /// the update, which has no commits to carry, and returns the catch-up's
    /// request for what it holds, which it answers itself.
    fn rejoin(sandbox: &Sandbox, src: &Path, copy: &Path, head: &str) -> (Laptop, u64) {
        let mut laptop = Laptop::start(sandbox);
        laptop.catches_up = false;
        laptop.hello(
            sandbox,
            Some(vec![Have {
                source: source(src),
                oids: vec![head.to_owned()],
            }]),
        );
        let update = laptop.update(sandbox, copy, Duration::from_secs(5));
        assert!(update.bundle.is_empty(), "{:?}", update.pieces);
        match laptop.next(Duration::from_secs(5)) {
            (id, Request::MirrorManifest { .. }) => (laptop, id),
            (_, other) => panic!("expected the catch-up, got {other:?}"),
        }
    }

    /// Takes the catch-up's batches of files until it is done, and returns
    /// every change in them.
    fn catch_up(&mut self) -> Vec<Change> {
        let mut changes = Vec::new();
        loop {
            match self.next(Duration::from_secs(10)) {
                (id, Request::MirrorFiles { changes: batch, .. }) => {
                    changes.extend(batch);
                    self.ack(id, Ack::default());
                }
                (id, Request::MirrorCaughtUp { .. }) => {
                    self.ack(id, Ack::default());
                    return changes;
                }
                (_, other) => panic!("expected the catch-up's files, got {other:?}"),
            }
        }
    }
}

#[test]
fn a_laptop_that_reconnects_is_sent_only_the_files_saved_while_it_was_away() {
    let (sandbox, one, mut laptop) = server_with_a_mirrored_tree("mirror-away");
    let src = sandbox.dir.join("src/app");
    let copy = sandbox.dir.join("laptop.git");
    let head = head(&sandbox, &one);
    // Untracked files the laptop holds as the server does when it leaves.
    for (path, text) in [("kept.txt", "kept\n"), ("notes", "notes\n")] {
        fs::write(one.join(path), text).unwrap();
        laptop.file(&one, path, Duration::from_secs(2));
    }
    drop(laptop);
    hub_gone(&sandbox);

    // Three saves while it is away: a tracked file, a new one, and one it
    // holds an older copy of.
    fs::write(one.join("README"), "away\n").unwrap();
    fs::write(one.join("new.rs"), "fn main() {}\n").unwrap();
    fs::write(one.join("notes"), "notes, more\n").unwrap();

    let (mut laptop, id) = Laptop::rejoin(&sandbox, &src, &copy, &head);
    let holds = vec![
        Outside {
            path: "kept.txt".into(),
            held: held(b"kept\n"),
        },
        Outside {
            path: "notes".into(),
            held: held(b"notes\n"),
        },
    ];
    laptop.ack(id, manifest(head, holds));
    let mut changes = laptop.catch_up();
    changes.sort_by(|a, b| changed(a).cmp(changed(b)));
    let unpacked: Vec<(String, Vec<u8>)> = changes
        .iter()
        .map(|change| match change {
            Change::File { path, data, .. } => (path.clone(), unpack(data)),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        unpacked,
        [
            ("README".to_owned(), b"away\n".to_vec()),
            ("new.rs".to_owned(), b"fn main() {}\n".to_vec()),
            ("notes".to_owned(), b"notes, more\n".to_vec()),
        ]
    );
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(!status.contains("may be missing"), "{status}");
}

#[test]
fn a_laptop_that_reconnects_to_a_restarted_hub_is_sent_only_the_one_file_changed_in_a_large_tree() {
    let sandbox = server("mirror-large-tree");
    let src = repo(&sandbox);
    fs::create_dir_all(src.join("src")).unwrap();
    for n in 0..2000 {
        fs::write(src.join(format!("src/f{n}.rs")), format!("// {n}\n")).unwrap();
    }
    git(&sandbox, &src, &["add", "src"]);
    git(&sandbox, &src, &["commit", "-q", "-m", "many"]);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let head = head(&sandbox, &one);
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(30));
    laptop.caught_up();
    // Uncommitted work the laptop holds when it leaves, which a hub that
    // starts afresh does not know it sent.
    fs::write(one.join("README"), "wip\n").unwrap();
    laptop.file(&one, "README", Duration::from_secs(2));
    fs::write(one.join("wip.rs"), "// wip\n").unwrap();
    laptop.file(&one, "wip.rs", Duration::from_secs(2));
    drop(laptop);
    hub_gone(&sandbox);

    fs::write(one.join("src/f1234.rs"), "// changed\n").unwrap();
    let (mut laptop, id) = Laptop::rejoin(&sandbox, &src, &copy, &head);
    let holds = vec![
        Outside {
            path: "README".into(),
            held: held(b"wip\n"),
        },
        Outside {
            path: "wip.rs".into(),
            held: held(b"// wip\n"),
        },
    ];
    laptop.ack(id, manifest(head, holds));
    let changes = laptop.catch_up();
    let [Change::File { path, data, .. }] = changes.as_slice() else {
        panic!("{changes:?}");
    };
    assert_eq!(path, "src/f1234.rs");
    assert_eq!(unpack(data), b"// changed\n");
    assert!(laptop.hears_nothing(Duration::from_secs(1)));
    // The hello, the repository without a bundle, the catch-up and the
    // one file: a few KB, not the tree.
    let read = laptop.read.load(Ordering::SeqCst);
    assert!(read < 32 * 1024, "{read} B");
}

#[test]
fn a_catch_up_removes_what_the_laptop_holds_that_the_server_has_not_or_ignores() {
    let sandbox = server("mirror-catch-up-removed");
    let src = repo(&sandbox);
    fs::write(src.join(".gitignore"), "node_modules/\n").unwrap();
    fs::write(src.join("LICENSE"), "mine\n").unwrap();
    git(&sandbox, &src, &["add", ".gitignore", "LICENSE"]);
    git(&sandbox, &src, &["commit", "-q", "-m", "ignore"]);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    // Removed on the server while the laptop was away; and a file the
    // server ignores, which the laptop holds as untracked.
    fs::remove_file(one.join("README")).unwrap();
    fs::create_dir_all(one.join("node_modules")).unwrap();
    fs::write(one.join("node_modules/x.js"), "x\n").unwrap();
    // A link out of the tree, through which the laptop's word must not have
    // the hub look.
    let elsewhere = sandbox.dir.join("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    fs::write(elsewhere.join("secret"), "secret\n").unwrap();
    std::os::unix::fs::symlink(&elsewhere, one.join("out")).unwrap();

    let mut laptop = Laptop::start(&sandbox);
    laptop.catches_up = false;
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    let holds = vec![
        // Untracked there, and gone from the server.
        Outside {
            path: "stray.log".into(),
            held: held(b"stray\n"),
        },
        Outside {
            path: "node_modules/x.js".into(),
            held: held(b"x\n"),
        },
        // Removed there, though the server has it as HEAD does.
        Outside {
            path: "LICENSE".into(),
            held: None,
        },
        // Never anything outside the tree, on the laptop's word.
        Outside {
            path: "../outside".into(),
            held: held(b"x\n"),
        },
        Outside {
            path: "out/secret".into(),
            held: held(b"mine\n"),
        },
    ];
    laptop.ack(id, manifest(head(&sandbox, &one), holds));
    let mut changes = laptop.catch_up();
    changes.sort_by(|a, b| changed(a).cmp(changed(b)));
    let removed = |path: &str| Change::Removed { path: path.into() };
    assert_eq!(
        changes,
        [
            Change::File {
                path: "LICENSE".into(),
                data: pack(b"mine\n"),
                exec: false,
            },
            removed("README"),
            removed("node_modules/x.js"),
            Change::Link {
                path: "out".into(),
                target: elsewhere.to_str().unwrap().into(),
            },
            removed("stray.log"),
        ]
    );
}

#[test]
fn untracked_files_a_laptop_held_when_it_caught_up_are_removed_there_once_removed_on_the_server() {
    let (sandbox, _, one, copy) = server_with_a_tree("mirror-catch-up-held");
    // Saved before the hub started, and held by the laptop as they are.
    fs::create_dir_all(one.join("gen")).unwrap();
    for name in ["a.txt", "b.txt"] {
        fs::write(one.join("gen").join(name), name).unwrap();
    }
    let mut laptop = Laptop::start(&sandbox);
    laptop.catches_up = false;
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    let holds = ["a.txt", "b.txt"]
        .map(|name| Outside {
            path: format!("gen/{name}"),
            held: held(name.as_bytes()),
        })
        .to_vec();
    laptop.ack(id, manifest(head(&sandbox, &one), holds));
    assert_eq!(laptop.catch_up(), []);

    // Removed whole, so its files are known only as the laptop said it
    // holds them, since the hub never sent them.
    fs::remove_dir_all(one.join("gen")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut removed = std::collections::BTreeSet::new();
    while removed.len() < 2 {
        let left = deadline.saturating_duration_since(Instant::now());
        for change in laptop.files(&one, left) {
            let Change::Removed { path } = change else {
                panic!("{change:?}");
            };
            removed.insert(path);
        }
    }
    assert_eq!(
        removed,
        ["gen/a.txt".to_owned(), "gen/b.txt".to_owned()].into()
    );
}

#[test]
fn a_catch_up_sends_nothing_while_the_laptops_copy_is_at_another_commit_and_runs_again_with_the_next_save()
 {
    let (sandbox, _, one, copy) = server_with_a_tree("mirror-catch-up-head");
    fs::write(one.join("early"), "early\n").unwrap();
    let mut laptop = Laptop::start(&sandbox);
    laptop.catches_up = false;
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    // At another commit, as when the tree's HEAD moved on the server while
    // the copy caught up, so what it holds outside HEAD counts from it.
    laptop.ack(id, manifest("0".repeat(40), Vec::new()));
    assert!(laptop.hears_nothing(Duration::from_secs(1)));

    fs::write(one.join("later"), "later\n").unwrap();
    let (id, request) = laptop.next(Duration::from_secs(2));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    laptop.ack(id, manifest(head(&sandbox, &one), Vec::new()));
    let mut sent: Vec<String> = laptop
        .catch_up()
        .iter()
        .map(|change| changed(change).to_owned())
        .collect();
    sent.sort();
    assert_eq!(sent, ["early", "later"]);
}

#[test]
fn a_catch_up_sends_a_transcript_from_the_laptops_length_or_whole_once_its_start_differs() {
    let sandbox = server("mirror-catch-up-folder");
    let src = repo(&sandbox);
    let one = tree(&sandbox, "1");
    add_tree(&sandbox, &src, &one, Some("feature"));
    let copy = bare(&sandbox);
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    // Longer than the start a catch-up compares, and grown since the
    // laptop's copy.
    let lines: String = (0..1000).map(|n| format!("{{\"n\":{n:090}}}\n")).collect();
    assert!(lines.len() > 64 * 1024);
    let grown = folder.join("grown.jsonl");
    fs::write(&grown, &lines).unwrap();
    append(&grown, "{\"n\":\"new\"}\n");
    // Rewritten on the server since: the laptop's copy starts otherwise.
    fs::write(folder.join("rewritten.jsonl"), "{\"compacted\":true}\n").unwrap();
    fs::write(folder.join("meta.json"), "{}").unwrap();
    // A folder that leads out of it on the server, through which the
    // laptop's word must not have the hub read.
    let outside = sandbox.dir.join("secrets");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("key.json"), "{\"secret\":true}").unwrap();
    std::os::unix::fs::symlink(&outside, folder.join("out")).unwrap();

    let mut laptop = Laptop::start(&sandbox);
    laptop.catches_up = false;
    laptop.hello(&sandbox, Some(Vec::new()));
    laptop.update(&sandbox, &copy, Duration::from_secs(5));
    let (id, request) = laptop.next(Duration::from_secs(5));
    assert!(
        matches!(request, Request::MirrorManifest { .. }),
        "{request:?}"
    );
    let kept = |path: &str, bytes: &[u8], compared: usize| Kept {
        path: path.into(),
        len: bytes.len() as u64,
        hash: *blake3::hash(&bytes[..compared]).as_bytes(),
    };
    let old = b"{\"session\":1}\n";
    let ack = Ack {
        manifest: Some(Box::new(Manifest {
            head: head(&sandbox, &one),
            files: Vec::new(),
            folders: vec![Holding {
                folder: folder.to_str().unwrap().into(),
                files: vec![
                    kept("grown.jsonl", lines.as_bytes(), 64 * 1024),
                    kept("rewritten.jsonl", old, old.len()),
                    kept("meta.json", b"{}", 2),
                    kept("gone.json", b"{}", 2),
                    kept("out/key.json", b"{}", 2),
                ],
            }],
        })),
        ..Ack::default()
    };
    laptop.ack(id, ack);
    let mut changes = Vec::new();
    while let Some((id, request)) = laptop.recv(Duration::from_secs(1)) {
        match request {
            Request::MirrorFolder { changes: batch, .. } => changes.extend(batch),
            Request::MirrorCaughtUp { .. } => {}
            other => panic!("expected the folder's catch-up, got {other:?}"),
        }
        laptop.ack(id, Ack::default());
    }
    changes.sort_by(|a, b| changed(a).cmp(changed(b)));
    let [
        Change::Removed { path: gone },
        Change::Append {
            path: appended,
            offset,
            data: added,
        },
        Change::File {
            path: whole,
            data: rewritten,
            ..
        },
    ] = changes.as_slice()
    else {
        panic!("{changes:?}");
    };
    assert_eq!(gone, "gone.json");
    assert_eq!(
        (appended.as_str(), *offset),
        ("grown.jsonl", lines.len() as u64)
    );
    assert_eq!(unpack(added), b"{\"n\":\"new\"}\n");
    assert_eq!(whole, "rewritten.jsonl");
    assert_eq!(unpack(rewritten), b"{\"compacted\":true}\n");
}

#[test]
fn a_laptop_holding_a_copy_of_a_repository_the_server_no_longer_has_is_told_to_remove_it() {
    let (sandbox, src, _, copy) = server_with_a_tree("mirror-gone");
    // A repository with a tree under the roots that cannot be read, which
    // says nothing of whether it is gone, so the laptop keeps its copy.
    let broken = sandbox.dir.join("src/broken");
    fs::create_dir_all(&broken).unwrap();
    git(&sandbox, &broken, &["init", "-q", "-b", "main"]);
    commit(&sandbox, &broken, "one");
    let path = sandbox.dir.join(".treehouse/broken/1/broken");
    add_tree(&sandbox, &broken, &path, Some("feature"));
    let unread = source(&broken);
    fs::write(broken.join(".git/config"), "[[[not git's\n").unwrap();
    let mut laptop = Laptop::start(&sandbox);
    laptop.hello(
        &sandbox,
        Some(vec![
            Have {
                source: "/srv/elsewhere.git".into(),
                oids: Vec::new(),
            },
            Have {
                source: unread,
                oids: Vec::new(),
            },
            Have {
                source: source(&src),
                oids: Vec::new(),
            },
        ]),
    );
    assert_eq!(
        told_gone(&sandbox, &mut laptop, &copy),
        ["/srv/elsewhere.git"]
    );
}

/// The repositories a laptop that has joined is told to remove, taking the
/// server's repositories into `copy` as they come.
fn told_gone(sandbox: &Sandbox, laptop: &mut Laptop, copy: &Path) -> Vec<String> {
    let mut gone = Vec::new();
    let mut bundle = Vec::new();
    while let Some((id, request)) = laptop.recv(Duration::from_secs(2)) {
        let ack = match request {
            Request::MirrorGone { repo } => {
                gone.push(repo);
                Ack::default()
            }
            Request::MirrorPiece { data, .. } => {
                bundle.extend(data);
                Ack::default()
            }
            Request::Mirror { repo, .. } => {
                let update = Update {
                    id,
                    repo,
                    bundle: std::mem::take(&mut bundle),
                    pieces: Vec::new(),
                };
                laptop.answer(sandbox, copy, &update);
                continue;
            }
            other => panic!("{other:?}"),
        };
        laptop.ack(id, ack);
    }
    gone
}

#[test]
fn a_laptop_keeps_every_copy_when_a_root_is_missing_or_a_tree_leads_to_no_repository() {
    for case in ["missing root", "lost tree"] {
        let (sandbox, src, _, copy) = server_with_a_tree("mirror-gone-incomplete");
        if case == "missing root" {
            fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
            sandbox.write(
                ".config/tether/mirror.toml",
                "roots = [\"~/.treehouse\", \"~/unmounted\"]\n",
            );
        } else {
            // A tree whose repository cannot be found from it, which may be
            // the repository a copy is of.
            let lost = sandbox.dir.join(".treehouse/lost/1/lost");
            fs::create_dir_all(&lost).unwrap();
            fs::write(
                lost.join(".git"),
                "gitdir: /srv/elsewhere.git/worktrees/lost\n",
            )
            .unwrap();
        }
        let mut laptop = Laptop::start(&sandbox);
        laptop.hello(
            &sandbox,
            Some(vec![
                Have {
                    source: "/srv/elsewhere.git".into(),
                    oids: Vec::new(),
                },
                Have {
                    source: source(&src),
                    oids: Vec::new(),
                },
            ]),
        );
        assert_eq!(
            told_gone(&sandbox, &mut laptop, &copy),
            Vec::<String>::new(),
            "{case}"
        );
    }
}

/// A `tether connect` whose stand-in ssh passes what the test writes to
/// `to` on to it, and what it sends to `from`, both named pipes.
struct Connect {
    child: Child,
    to: fs::File,
    /// What the laptop sends, read on a thread so a laptop that never
    /// answers fails the test instead of hanging it.
    from: Receiver<Message>,
    /// The id the next request takes.
    id: u64,
}

impl Connect {
    fn start(sandbox: &Sandbox) -> Connect {
        let (to, from) = (
            sandbox.dir.join("to-laptop"),
            sandbox.dir.join("from-laptop"),
        );
        for fifo in [&to, &from] {
            // Left by a connect before, as after a reboot.
            let _ = fs::remove_file(fifo);
            let made = Command::new("mkfifo").arg(fifo).status().unwrap();
            assert!(made.success());
        }
        sandbox.fake(
            "ssh",
            &format!(
                "echo '{}'\ncat '{}' &\nexec cat > '{}'",
                wire::HELLO,
                to.display(),
                from.display()
            ),
        );
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = sandbox
            .tether(&["connect", "--foreground", "devbox"])
            .env("TETHER_PORT", port.to_string())
            .stderr(fs::File::create(sandbox.dir.join("connect.log")).unwrap())
            .spawn()
            .unwrap();
        let to = fs::File::options().write(true).open(&to).unwrap();
        let mut from = BufReader::new(fs::File::open(&from).unwrap());
        let mut hello = String::new();
        from.read_line(&mut hello).unwrap();
        assert_eq!(hello.trim_end(), wire::HELLO);
        let (sent, received) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = wire::Reader::default();
            while let Some(message) = reader.read(&mut from) {
                if sent.send(message).is_err() {
                    break;
                }
            }
        });
        Connect {
            child,
            to,
            from: received,
            id: 1,
        }
    }

    /// The laptop's next message; a while coming when the laptop first
    /// compresses a file near the cap, which takes a debug build a while.
    fn next(&self) -> Message {
        self.from
            .recv_timeout(Duration::from_secs(120))
            .expect("the laptop sent nothing within 120 s")
    }

    /// Sends a request as the server would, and returns the laptop's ack.
    fn request(&mut self, request: Request) -> Ack {
        let id = self.id;
        self.id += 1;
        let frame = wire::frame_on(wire::BULK, &Message::Request { id, request });
        self.to.write_all(&frame).unwrap();
        match self.next() {
            Message::Ack { id: acked, ack } if acked == id => ack,
            other => panic!("expected the ack to {id}, got {other:?}"),
        }
    }

    fn hello(&mut self, home: &str) -> Ack {
        self.request(Request::MirrorHello { home: home.into() })
    }

    /// Sends `repo` with a bundle of `src`'s `refs`, in three pieces, and
    /// returns the ack to the first piece refused or else to the update.
    fn mirror(&mut self, sandbox: &Sandbox, src: &Path, repo: &Repo, refs: &[&str]) -> Ack {
        let file = sandbox.dir.join("server.bundle");
        let mut args = vec!["bundle", "create", "-q", file.to_str().unwrap()];
        args.extend(refs);
        git(sandbox, src, &args);
        let data = fs::read(&file).unwrap();
        let mut offset = 0;
        for piece in data.chunks(data.len().div_ceil(3)) {
            let ack = self.request(Request::MirrorPiece {
                repo: repo.source.clone(),
                offset,
                data: piece.to_vec(),
            });
            if ack.error.is_some() {
                return ack;
            }
            offset += piece.len() as u64;
        }
        self.request(Request::Mirror {
            repo: repo.clone(),
            bundle: offset,
        })
    }
}

impl Drop for Connect {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Where the laptop keeps the trees it took over.
fn takeover(sandbox: &Sandbox) -> PathBuf {
    sandbox.dir.join(".local/state/tether/mirror/takeover.json")
}

/// Takes over every tree on the laptop, without asking whether the server
/// is up, and returns what it printed.
fn take_over(sandbox: &Sandbox, connect: &mut Connect) -> String {
    take_over_with(sandbox, connect, &["takeover", "--force"]).0
}

/// Runs `args`, a takeover that takes trees over, answering the request
/// the laptop's `tether connect` sends the server for it, and returns what
/// it printed and the trees the request named.
fn take_over_with(
    sandbox: &Sandbox,
    connect: &mut Connect,
    args: &[&str],
) -> (String, Vec<Writing>) {
    let takeover = sandbox
        .tether(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let Message::Request {
        id,
        request: Request::MirrorWriting { writing },
    } = connect.next()
    else {
        panic!("expected the trees the laptop writes now");
    };
    let frame = wire::frame_on(
        wire::BULK,
        &Message::Ack {
            id,
            ack: Ack::default(),
        },
    );
    connect.to.write_all(&frame).unwrap();
    let out = takeover.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", common::stderr(&out));
    (stdout(&out), writing)
}

/// A laptop with the mirror on, its `tether connect` greeted by the
/// server, and the server's repository, which here only makes the bundles.
fn laptop(test: &str) -> (Sandbox, PathBuf, Connect) {
    let sandbox = Sandbox::new(test);
    let src = repo(&sandbox);
    fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    sandbox.write(".config/tether/mirror.toml", "enabled = true\n");
    let mut connect = Connect::start(&sandbox);
    let ack = connect.hello(sandbox.dir.to_str().unwrap());
    assert_eq!(ack.holding, Some(Vec::new()), "{ack:?}");
    (sandbox, src, connect)
}

/// The server's repository as the mirror sends it: its main branch, at
/// `oid`, and `trees`.
fn sent(src: &Path, oid: &str, trees: Vec<Tree>) -> Repo {
    Repo {
        source: source(src),
        branches: vec![wire::Branch {
            name: "main".into(),
            oid: oid.into(),
            upstream: None,
        }],
        remotes: Vec::new(),
        tracking: Vec::new(),
        trees,
    }
}

fn at(path: &Path, branch: Option<&str>, oid: &str) -> Tree {
    Tree {
        path: path.to_str().unwrap().into(),
        branch: branch.map(Into::into),
        oid: oid.into(),
    }
}

#[test]
fn a_laptop_puts_each_tree_at_its_path_then_moves_only_its_head_and_index() {
    let (sandbox, src, mut connect) = laptop("mirror-laptop");
    let (one, two) = (tree(&sandbox, "1"), tree(&sandbox, "2"));
    let head = head(&sandbox, &src);
    let mut repo = sent(
        &src,
        &head,
        vec![at(&one, Some("main"), &head), at(&two, None, &head)],
    );
    repo.branches[0].upstream = Some(Upstream {
        remote: "origin".into(),
        merge: "refs/heads/main".into(),
    });
    repo.remotes = vec![Remote {
        name: "origin".into(),
        url: "git@example.com:me/app.git".into(),
        fetch: vec!["+refs/heads/*:refs/remotes/origin/*".into()],
    }];
    repo.tracking = vec![Ref {
        name: "refs/remotes/origin/main".into(),
        oid: head.clone(),
    }];
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let states: Vec<&TreeState> = ack.trees.iter().map(|tree| &tree.state).collect();
    assert_eq!(states, [&TreeState::InStep, &TreeState::InStep]);
    assert_eq!(
        git(&sandbox, &one, &["symbolic-ref", "HEAD"]),
        "refs/heads/main"
    );
    assert_eq!(self::head(&sandbox, &one), head);
    assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "one\n");
    assert!(!on_a_branch(&two));
    assert_eq!(self::head(&sandbox, &two), head);
    assert_eq!(fs::read_to_string(two.join("README")).unwrap(), "one\n");
    // Its upstream and remote as on the server, so a push goes where it
    // would from there.
    assert_eq!(
        git(
            &sandbox,
            &one,
            &["rev-parse", "--abbrev-ref", "main@{upstream}"]
        ),
        "origin/main"
    );
    assert_eq!(
        git(&sandbox, &one, &["remote", "get-url", "origin"]),
        "git@example.com:me/app.git"
    );
    // A worktree of tether's own repository, in its durable state
    // directory.
    let common = git(
        &sandbox,
        &one,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    );
    assert!(
        Path::new(&common).starts_with(sandbox.dir.join(".local/state/tether")),
        "{common}"
    );

    // `tether mirror status` on the laptop asks the hub, which counts
    // what each tree is behind.
    let status = sandbox
        .tether(&["mirror", "status"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let message = connect.next();
    let Message::Request {
        id,
        request: Request::MirrorStatus,
    } = message
    else {
        panic!("expected a mirror status request, got {message:?}");
    };
    let trees = vec![TreeStatus {
        path: one.to_str().unwrap().into(),
        branch: Some("main".into()),
        oid: head.clone(),
        state: TreeState::Behind(2),
        stale: false,
        skipped: Vec::new(),
        caught_up: None,
    }];
    let frame = wire::frame(&Message::Ack {
        id,
        ack: Ack {
            laptop: Some("mac".into()),
            trees,
            ..Ack::default()
        },
    });
    connect.to.write_all(&frame).unwrap();
    let status = stdout(&status.wait_with_output().unwrap());
    assert_eq!(
        status,
        format!(
            "mirror: on, 1 tree\n  {}: on main at {}, 2 commits behind, not caught up yet\n",
            one.display(),
            &head[..10]
        )
    );

    // A commit on the server moves each tree's HEAD and index, not its
    // files, which come apart.
    fs::write(src.join("README"), "two\n").unwrap();
    git(&sandbox, &src, &["commit", "-q", "-am", "two"]);
    let next = self::head(&sandbox, &src);
    repo.branches[0].oid = next.clone();
    for tree in &mut repo.trees {
        tree.oid = next.clone();
    }
    let range = format!("^{head}");
    let ack = connect.mirror(&sandbox, &src, &repo, &["main", &range]);
    assert_eq!(ack.error, None, "{ack:?}");
    for tree in [&one, &two] {
        assert_eq!(self::head(&sandbox, tree), next);
        assert_eq!(
            git(&sandbox, tree, &["diff", "--cached", "--name-only"]),
            ""
        );
        assert_eq!(fs::read_to_string(tree.join("README")).unwrap(), "one\n");
    }
    assert!(!on_a_branch(&two));

    // What the next hello says the laptop holds.
    let ack = connect.hello(sandbox.dir.to_str().unwrap());
    assert_eq!(
        ack.holding,
        Some(vec![Have {
            source: repo.source.clone(),
            oids: {
                let mut oids = vec![head.clone(), next.clone()];
                oids.sort();
                oids
            },
        }])
    );

    // Gone from the server, so gone here.
    repo.trees.clear();
    let ack = connect.request(Request::Mirror { repo, bundle: 0 });
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!one.exists());
    assert!(!two.exists());
}

#[test]
fn a_laptop_leaves_alone_every_path_it_did_not_make_or_may_not_write() {
    let (sandbox, src, mut connect) = laptop("mirror-refuse");
    let head = head(&sandbox, &src);

    // A folder of the user's, a clone of theirs, and a worktree of it.
    let folder = tree(&sandbox, "7");
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("notes"), "mine\n").unwrap();
    let clone = tree(&sandbox, "8");
    fs::create_dir_all(&clone).unwrap();
    git(&sandbox, &clone, &["init", "-q", "-b", "main"]);
    fs::write(clone.join("notes"), "mine\n").unwrap();
    git(&sandbox, &clone, &["add", "notes"]);
    git(&sandbox, &clone, &["commit", "-q", "-m", "mine"]);
    let theirs = tree(&sandbox, "9");
    add_tree(&sandbox, &clone, &theirs, Some("other"));
    let mine = self::head(&sandbox, &clone);
    // Outside this laptop's home, plainly and through `..`.
    let name = sandbox.dir.file_name().unwrap().to_str().unwrap();
    let outside = sandbox.dir.with_file_name(format!("{name}-outside"));
    let climbing = sandbox
        .dir
        .join(format!(".treehouse/../../{name}-climbing"));
    let escaped = sandbox.dir.with_file_name(format!("{name}-climbing"));
    for path in [&outside, &escaped] {
        let _ = fs::remove_dir_all(path);
    }

    let ours = tree(&sandbox, "1");
    let trees = [&ours, &folder, &clone, &theirs, &outside, &climbing]
        .into_iter()
        .map(|path| at(path, Some("main"), &head))
        .collect();
    let mut repo = sent(&src, &head, trees);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(ack.trees[0].state, TreeState::InStep, "{ack:?}");
    for tree in &ack.trees[1..] {
        assert!(matches!(tree.state, TreeState::Refused(_)), "{tree:?}");
    }
    let untouched = |sandbox: &Sandbox| {
        assert_eq!(fs::read_to_string(folder.join("notes")).unwrap(), "mine\n");
        assert!(!folder.join(".git").exists());
        for (dir, branch) in [(&clone, "refs/heads/main"), (&theirs, "refs/heads/other")] {
            assert_eq!(git(sandbox, dir, &["symbolic-ref", "HEAD"]), branch);
            assert_eq!(self::head(sandbox, dir), mine);
            assert_eq!(git(sandbox, dir, &["status", "--porcelain"]), "");
        }
        assert!(!outside.exists());
        assert!(!escaped.exists());
    };
    untouched(&sandbox);

    // Gone from the server: only what tether made goes.
    repo.trees.clear();
    let ack = connect.request(Request::Mirror { repo, bundle: 0 });
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!ours.exists());
    untouched(&sandbox);
}

#[test]
fn a_laptop_with_the_mirror_off_or_another_home_writes_nothing() {
    let sandbox = Sandbox::new("mirror-home");
    let src = repo(&sandbox);
    let home = sandbox.dir.to_str().unwrap().to_owned();
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let mut connect = Connect::start(&sandbox);
    // Each refused on its own: a bundle's pieces, and an update with no
    // bundle, as one to a laptop that holds every commit is.
    let refused = |connect: &mut Connect| {
        let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
        assert!(ack.error.is_some(), "{ack:?}");
        let ack = connect.request(Request::Mirror {
            repo: repo.clone(),
            bundle: 0,
        });
        assert!(ack.error.is_some(), "{ack:?}");
        assert!(!one.exists());
        // Not even its pieces or a copy were kept.
        assert!(!sandbox.dir.join(".local/state/tether/mirror").exists());
    };

    // No mirror.toml, so the mirror is off.
    let ack = connect.hello(&home);
    assert_eq!((&ack.holding, &ack.error), (&None, &None), "{ack:?}");
    refused(&mut connect);

    // On, with a server whose home is another.
    fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    sandbox.write(".config/tether/mirror.toml", "enabled = true\n");
    let ack = connect.hello("/home/someone-else");
    assert_eq!(ack.holding, None);
    assert!(
        ack.error
            .as_deref()
            .is_some_and(|e| e.contains("/home/someone-else")),
        "{ack:?}"
    );
    refused(&mut connect);
}

#[test]
fn a_laptop_writes_each_saved_file_into_its_tree_and_nothing_outside_it() {
    let (sandbox, src, mut connect) = laptop("mirror-laptop-files");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let files = |connect: &mut Connect, changes: Vec<Change>| {
        connect.request(Request::MirrorFiles {
            repo: repo.source.clone(),
            tree: one.to_str().unwrap().into(),
            changes,
        })
    };

    let ack = files(
        &mut connect,
        vec![
            Change::File {
                path: "README".into(),
                data: pack(b"edited\n"),
                exec: false,
            },
            Change::File {
                path: "src/deep/run.sh".into(),
                data: pack(b"#!/bin/sh\n"),
                exec: true,
            },
            Change::Link {
                path: "go".into(),
                target: "src/deep/run.sh".into(),
            },
        ],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "edited\n");
    let mode = fs::metadata(one.join("src/deep/run.sh"))
        .unwrap()
        .permissions();
    assert_ne!(
        std::os::unix::fs::PermissionsExt::mode(&mode) & 0o100,
        0,
        "not executable"
    );
    assert_eq!(
        fs::read_link(one.join("go")).unwrap(),
        Path::new("src/deep/run.sh")
    );
    // Written whole and moved into place, leaving nothing beside it.
    let names: Vec<String> = fs::read_dir(&one)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(".tether"))
        .collect();
    assert!(names.is_empty(), "{names:?}");

    // Removed, with the folders it leaves empty.
    let ack = files(
        &mut connect,
        vec![Change::Removed {
            path: "src/deep/run.sh".into(),
        }],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!one.join("src").exists());

    // Nothing outside the tree, nor its `.git`, by any path or link, nor
    // `.git` in another case, which a case-insensitive disk takes for it.
    let outside = sandbox.dir.join("outside");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("victim"), "mine\n").unwrap();
    std::os::unix::fs::symlink(&outside, one.join("escape")).unwrap();
    let git_file = fs::read_to_string(one.join(".git")).unwrap();
    for path in [
        "../outside/victim",
        "escape/victim",
        ".git",
        "a/.git/config",
        ".GIT",
        "a/.Git/config",
        "",
    ] {
        let ack = files(
            &mut connect,
            vec![Change::File {
                path: path.into(),
                data: pack(b"theirs\n"),
                exec: false,
            }],
        );
        assert!(ack.error.is_some(), "{path:?}: {ack:?}");
        // A removal there is refused, or finds nothing in the tree to remove.
        files(&mut connect, vec![Change::Removed { path: path.into() }]);
    }
    assert_eq!(
        fs::read_to_string(outside.join("victim")).unwrap(),
        "mine\n"
    );
    assert_eq!(fs::read_to_string(one.join(".git")).unwrap(), git_file);

    // A tree tether did not make, and a laptop in charge.
    let theirs = tree(&sandbox, "9");
    fs::create_dir_all(&theirs).unwrap();
    let ack = connect.request(Request::MirrorFiles {
        repo: repo.source.clone(),
        tree: theirs.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "notes".into(),
            data: pack(b"theirs\n"),
            exec: false,
        }],
    });
    assert!(ack.error.is_some(), "{ack:?}");
    assert!(!theirs.join("notes").exists());
    take_over(&sandbox, &mut connect);
    let ack = files(
        &mut connect,
        vec![Change::File {
            path: "README".into(),
            data: pack(b"server\n"),
            exec: false,
        }],
    );
    assert!(ack.error.is_some(), "{ack:?}");
    assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "edited\n");
}

#[test]
fn a_laptop_appends_only_at_its_copys_length_and_only_in_a_folder_its_templates_name_for_a_tree_it_holds()
 {
    let (sandbox, src, mut connect) = laptop("mirror-laptop-folder");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let folder = transcripts(&sandbox, &one);
    let send = |connect: &mut Connect, tree: &Path, folder: &Path, changes: Vec<Change>| {
        connect.request(Request::MirrorFolder {
            repo: repo.source.clone(),
            tree: tree.to_str().unwrap().into(),
            folder: folder.to_str().unwrap().into(),
            changes,
        })
    };
    let grow = |path: &str, offset: u64, text: &[u8]| Change::Append {
        path: path.into(),
        offset,
        data: pack(text),
    };

    // A first piece put in place whole, then the lines after it, in a
    // folder made for it, private.
    let ack = send(
        &mut connect,
        &one,
        &folder,
        vec![
            Change::File {
                path: "s.jsonl".into(),
                data: pack(b"a\n"),
                exec: false,
            },
            grow("s.jsonl", 2, b"b\n"),
            grow("s/subagents/agent.jsonl", 0, b"c\n"),
        ],
    );
    assert_eq!((ack.error, ack.lengths), (None, Vec::new()));
    let session = folder.join("s.jsonl");
    assert_eq!(fs::read(&session).unwrap(), b"a\nb\n");
    assert_eq!(
        fs::read(folder.join("s/subagents/agent.jsonl")).unwrap(),
        b"c\n"
    );
    let mode = fs::metadata(&folder).unwrap().permissions();
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&mode) & 0o077, 0);

    // At another length, or none, an append is left out and the length
    // said; an empty one at the right length asks and changes nothing.
    let ack = send(
        &mut connect,
        &one,
        &folder,
        vec![
            grow("s.jsonl", 1, b"x\n"),
            grow("s.jsonl", 4, b""),
            grow("missing.jsonl", 5, b"x\n"),
        ],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(
        ack.lengths,
        [
            Length {
                path: "s.jsonl".into(),
                len: 4,
            },
            Length {
                path: "missing.jsonl".into(),
                len: 0,
            },
        ]
    );
    assert_eq!(fs::read(&session).unwrap(), b"a\nb\n");
    assert!(!folder.join("missing.jsonl").exists());

    // Never through a link, out of the folder, into a folder none of this
    // laptop's own templates names for the tree, though named after it, or
    // for a tree tether did not make.
    let outside = sandbox.dir.join("outside");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("victim"), "mine\n").unwrap();
    std::os::unix::fs::symlink(outside.join("victim"), folder.join("link.jsonl")).unwrap();
    std::os::unix::fs::symlink(&outside, folder.join("escape")).unwrap();
    for path in ["link.jsonl", "escape/victim", "../../outside/victim"] {
        let ack = send(
            &mut connect,
            &one,
            &folder,
            vec![grow(path, 5, b"theirs\n")],
        );
        assert!(
            ack.error.is_some() || !ack.lengths.is_empty(),
            "{path}: {ack:?}"
        );
    }
    assert_eq!(fs::read(outside.join("victim")).unwrap(), b"mine\n");
    let theirs = tree(&sandbox, "9");
    fs::create_dir_all(&theirs).unwrap();
    for (tree, folder) in [
        (&one, sandbox.dir.join(".claude/projects/elsewhere")),
        (&one, sandbox.dir.join(".ssh").join(key(&one))),
        (&one, transcripts(&sandbox, &theirs)),
        (&theirs, transcripts(&sandbox, &theirs)),
    ] {
        let ack = send(
            &mut connect,
            tree,
            &folder,
            vec![grow("s.jsonl", 0, b"x\n")],
        );
        assert!(ack.error.is_some(), "{folder:?}: {ack:?}");
        assert!(!folder.exists());
    }

    // A removal never makes a folder, and one that empties a folder, as
    // keel's run moving to its archive does, removes it, and nothing above.
    let run = run_folder(&sandbox, &one);
    let ack = send(
        &mut connect,
        &one,
        &run,
        vec![Change::Removed {
            path: "status.json".into(),
        }],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!sandbox.dir.join(".local/state/keel").exists());
    let status = |data: &[u8]| Change::File {
        path: "status.json".into(),
        data: pack(data),
        exec: false,
    };
    let ack = send(&mut connect, &one, &run, vec![status(b"{}")]);
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(run.join("status.json").is_file());
    let ack = send(
        &mut connect,
        &one,
        &run,
        vec![Change::Removed {
            path: "status.json".into(),
        }],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!run.exists());
    assert!(run.parent().unwrap().is_dir());
    // An append there now finds nothing, says so, and makes nothing.
    let ack = send(
        &mut connect,
        &one,
        &run,
        vec![grow("decisions.tsv", 9, b"x\n")],
    );
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(
        ack.lengths,
        [Length {
            path: "decisions.tsv".into(),
            len: 0,
        }]
    );
    assert!(!run.exists());

    // Nor while the laptop is in charge.
    take_over(&sandbox, &mut connect);
    let ack = send(
        &mut connect,
        &one,
        &folder,
        vec![grow("s.jsonl", 4, b"c\n")],
    );
    assert!(ack.error.is_some(), "{ack:?}");
    assert_eq!(fs::read(&session).unwrap(), b"a\nb\n");
}

#[test]
fn a_laptop_writes_into_the_folders_its_own_mirror_toml_names_each_ending_in_the_trees_key() {
    let (sandbox, src, mut connect) = laptop("mirror-laptop-own-folders");
    sandbox.write(
        ".config/tether/mirror.toml",
        "enabled = true\nfolders = [\"~/notes/{key}\"]\n",
    );
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let mut send = |folder: &Path| {
        connect.request(Request::MirrorFolder {
            repo: repo.source.clone(),
            tree: one.to_str().unwrap().into(),
            folder: folder.to_str().unwrap().into(),
            changes: vec![Change::File {
                path: "n.md".into(),
                data: pack(b"notes\n"),
                exec: false,
            }],
        })
    };

    let notes = sandbox.dir.join("notes").join(key(&one));
    let ack = send(&notes);
    assert_eq!(ack.error, None, "{ack:?}");
    assert_eq!(fs::read(notes.join("n.md")).unwrap(), b"notes\n");
    // The defaults are not this laptop's folders now.
    let claude = transcripts(&sandbox, &one);
    let ack = send(&claude);
    assert!(ack.error.is_some(), "{ack:?}");
    assert!(!claude.exists());

    // A template the key does not end is refused, so no folder below a
    // tree's is written on the strength of it.
    sandbox.write(
        ".config/tether/mirror.toml",
        "enabled = true\nfolders = [\"~/notes/{key}/more\"]\n",
    );
    let ack = send(&notes.join("more"));
    assert!(
        ack.error.as_deref().is_some_and(|e| e.contains("{key}")),
        "{ack:?}"
    );
    assert!(!notes.join("more").exists());
}

#[test]
fn a_laptop_lists_what_its_tree_holds_outside_head_records_its_catch_up_and_removes_a_copy_gone_from_the_server()
 {
    let (sandbox, src, mut connect) = laptop("mirror-laptop-catch-up");
    fs::write(src.join("two"), "two\n").unwrap();
    git(&sandbox, &src, &["add", "two"]);
    git(&sandbox, &src, &["commit", "-q", "-m", "two"]);
    let one = tree(&sandbox, "1");
    let nine = tree(&sandbox, "9");
    let head = head(&sandbox, &src);
    let repo = sent(
        &src,
        &head,
        vec![at(&one, Some("main"), &head), at(&nine, None, &head)],
    );
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");

    // Changed, removed, new, a link, and what git ignores, which is left out.
    fs::write(one.join("README"), "mine\n").unwrap();
    fs::remove_file(one.join("two")).unwrap();
    fs::write(one.join("new.rs"), "fn main() {}\n").unwrap();
    fs::write(one.join(".gitignore"), "*.log\n").unwrap();
    fs::write(one.join("debug.log"), "noise\n").unwrap();
    std::os::unix::fs::symlink("README", one.join("go")).unwrap();
    // Its folder: a transcript longer than the start a catch-up compares,
    // and a file whole.
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(folder.join("s/subagents")).unwrap();
    let lines: String = (0..1000).map(|n| format!("{{\"n\":{n:090}}}\n")).collect();
    fs::write(folder.join("s.jsonl"), &lines).unwrap();
    fs::write(folder.join("s/subagents/a.jsonl"), "{}\n").unwrap();
    fs::write(folder.join("meta.json"), "{}").unwrap();

    let ask = |connect: &mut Connect| {
        connect.request(Request::MirrorManifest {
            repo: repo.source.clone(),
            tree: one.to_str().unwrap().into(),
        })
    };
    let ack = ask(&mut connect);
    assert_eq!(ack.error, None, "{ack:?}");
    let manifest = ack.manifest.unwrap();
    assert_eq!(manifest.head, head);
    let outside = |path: &str, held: Option<Held>| Outside {
        path: path.into(),
        held,
    };
    let mut files = manifest.files;
    files.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(
        files,
        [
            outside(".gitignore", self::held(b"*.log\n")),
            outside("README", self::held(b"mine\n")),
            outside(
                "go",
                Some(Held {
                    hash: *blake3::hash(b"README").as_bytes(),
                    kind: Kind::Link,
                })
            ),
            outside("new.rs", self::held(b"fn main() {}\n")),
            outside("two", None),
        ]
    );
    let [Holding { folder: at, files }] = manifest.folders.as_slice() else {
        panic!("{:?}", manifest.folders);
    };
    assert_eq!(Path::new(at), folder);
    let mut files = files.clone();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let kept = |path: &str, len: usize, compared: &[u8]| Kept {
        path: path.into(),
        len: len as u64,
        hash: *blake3::hash(compared).as_bytes(),
    };
    assert_eq!(
        files,
        [
            kept("meta.json", 2, b"{}"),
            kept("s.jsonl", lines.len(), &lines.as_bytes()[..64 * 1024]),
            kept("s/subagents/a.jsonl", 3, b"{}\n"),
        ]
    );

    // When it caught up, kept on this disk and shown by `tether mirror
    // status`.
    let ack = connect.request(Request::MirrorCaughtUp {
        repo: repo.source.clone(),
        tree: one.to_str().unwrap().into(),
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let kept = fs::read_to_string(
        sandbox
            .dir
            .join(".local/state/tether/mirror/caught-up.json"),
    )
    .unwrap();
    assert!(kept.contains(one.to_str().unwrap()), "{kept}");
    let status = sandbox
        .tether(&["mirror", "status"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let Message::Request {
        id,
        request: Request::MirrorStatus,
    } = connect.next()
    else {
        panic!("expected a mirror status request");
    };
    let trees = vec![TreeStatus {
        path: one.to_str().unwrap().into(),
        branch: Some("main".into()),
        oid: head.clone(),
        state: TreeState::InStep,
        stale: false,
        skipped: Vec::new(),
        caught_up: None,
    }];
    let frame = wire::frame(&Message::Ack {
        id,
        ack: Ack {
            laptop: Some("mac".into()),
            trees,
            ..Ack::default()
        },
    });
    connect.to.write_all(&frame).unwrap();
    let status = stdout(&status.wait_with_output().unwrap());
    assert!(
        status.contains(&format!(
            "{}: on main at {}, in step, caught up ",
            one.display(),
            &head[..10]
        )) && status.contains(" s ago\n"),
        "{status}"
    );

    // Neither listed nor removed while this laptop is in charge.
    take_over(&sandbox, &mut connect);
    assert!(ask(&mut connect).error.is_some());
    let gone = |connect: &mut Connect| {
        connect.request(Request::MirrorGone {
            repo: repo.source.clone(),
        })
    };
    assert!(gone(&mut connect).error.is_some());
    assert!(one.join("new.rs").exists());

    // Gone from the server: the tree and the copy go, and only those, so a
    // folder of the user's now at a tree's path stays.
    fs::remove_file(takeover(&sandbox)).unwrap();
    fs::remove_dir_all(&nine).unwrap();
    fs::create_dir_all(&nine).unwrap();
    fs::write(nine.join("notes"), "mine\n").unwrap();
    let ack = gone(&mut connect);
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(!one.exists());
    let repos = sandbox.dir.join(".local/state/tether/mirror/repos");
    assert_eq!(fs::read_dir(&repos).unwrap().count(), 0);
    assert_eq!(fs::read_to_string(nine.join("notes")).unwrap(), "mine\n");
}

/// Writes a Claude transcript `id` in `folder`, last on `branch`, with
/// `prompt` typed first, after a line Claude marks as meta and a command's
/// wrapper, neither of which is a title, changed `hours` ago.
fn session(folder: &Path, id: &str, branch: &str, prompt: &str, hours: u64) {
    fs::create_dir_all(folder).unwrap();
    let path = folder.join(format!("{id}.jsonl"));
    let lines = [
        serde_json::json!({"type": "user", "isMeta": true, "gitBranch": "main",
            "message": {"role": "user", "content": "Caveat: the messages below were generated by the user while running local commands."}}),
        serde_json::json!({"type": "user", "gitBranch": "main",
            "message": {"role": "user", "content": "<command-name>/clear</command-name>"}}),
        serde_json::json!({"type": "user", "gitBranch": branch,
            "message": {"role": "user", "content": prompt}}),
        serde_json::json!({"type": "assistant", "gitBranch": branch,
            "message": {"role": "assistant", "content": [{"type": "text", "text": "on it"}]}}),
    ];
    let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
    fs::write(&path, text).unwrap();
    aged(&path, hours);
}

/// Makes the file at `path` last changed `hours` ago.
fn aged(path: &Path, hours: u64) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(hours * 3600))
        .unwrap();
}

/// The wall clock in whole seconds since the Unix epoch, as tether records
/// times.
fn secs_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// The git tree of every file in `tree` that git does not ignore, worked
/// out here as handback works it out on the server.
fn working_tree(sandbox: &Sandbox, tree: &Path) -> String {
    let index = sandbox.dir.join("test.index");
    let _ = fs::remove_file(&index);
    for args in [&["add", "-A"][..], &["write-tree"]] {
        let out = Command::new("git")
            .arg("-C")
            .arg(tree)
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        if args == ["write-tree"] {
            return String::from_utf8(out.stdout).unwrap().trim_end().to_owned();
        }
    }
    unreachable!()
}

#[test]
fn a_takeover_lists_each_tree_with_its_sessions_and_refuses_the_servers_changes_after_a_restart() {
    let started = secs_now();
    let (sandbox, src, mut connect) = laptop("mirror-takeover");
    let (one, two, three) = (
        tree(&sandbox, "1"),
        tree(&sandbox, "2"),
        tree(&sandbox, "3"),
    );
    let head = head(&sandbox, &src);
    let repo = sent(
        &src,
        &head,
        vec![
            at(&one, Some("main"), &head),
            at(&two, None, &head),
            at(&three, None, &head),
        ],
    );
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    // The first caught up; the second caught up, then a catch-up of it is
    // cut off by the link dropping; the third never caught up.
    let tree_of = |tree: &Path| tree.to_str().unwrap().to_owned();
    for tree in [&one, &two] {
        let ack = connect.request(Request::MirrorCaughtUp {
            repo: repo.source.clone(),
            tree: tree_of(tree),
        });
        assert_eq!(ack.error, None, "{ack:?}");
    }
    let ack = connect.request(Request::MirrorManifest {
        repo: repo.source.clone(),
        tree: tree_of(&two),
    });
    assert_eq!(ack.error, None, "{ack:?}");

    // Six sessions on the first tree's branch, one named, one on another
    // branch, and one with nothing said in it yet.
    let folder = transcripts(&sandbox, &one);
    for n in 1..=6 {
        session(
            &folder,
            &format!("s{n}"),
            "main",
            &format!("prompt {n}"),
            7 - n,
        );
    }
    fs::create_dir_all(folder.join("s6")).unwrap();
    fs::write(
        folder.join("s6/custom-title.json"),
        "{\"customTitle\":\"Fix the \\u001b[2J  login\",\"by\":\"user\"}",
    )
    .unwrap();
    // The fifth named in its transcript, as Claude's `/rename` names it.
    let s5 = folder.join("s5.jsonl");
    append(
        &s5,
        "{\"type\":\"custom-title\",\"customTitle\":\"Named here\",\"sessionId\":\"s5\"}\n",
    );
    aged(&s5, 2);
    session(&folder, "elsewhere", "feature", "not here", 0);
    // A session whose name would put terminal commands in the line printed
    // to run it, which is left out.
    session(&folder, "s\u{1b}]0;x\u{7}", "main", "not shown", 0);
    // A session on this branch with nothing said in it.
    fs::write(
        folder.join("empty.jsonl"),
        "{\"type\":\"system\",\"gitBranch\":\"main\",\"content\":\"started\"}\n",
    )
    .unwrap();
    // Work on the server's tree that the laptop holds, which the takeover
    // leaves as it is, neither staged nor unstaged.
    fs::write(one.join("README"), "edited\n").unwrap();
    fs::write(one.join("new.rs"), "fn main() {}\n").unwrap();
    let status = git(&sandbox, &one, &["status", "--porcelain"]);
    assert_eq!(status, " M README\n?? new.rs");

    let (out, mut writing) = take_over_with(&sandbox, &mut connect, &["takeover", "--force"]);
    assert_eq!(git(&sandbox, &one, &["status", "--porcelain"]), status);
    // Told the server at once, over the link `tether connect` keeps up.
    writing.sort_by(|a, b| a.tree.cmp(&b.tree));
    assert_eq!(
        writing,
        [&one, &two, &three].map(|tree| Writing {
            repo: repo.source.clone(),
            tree: tree_of(tree),
        })
    );
    // Contact was when the server's hello arrived, which was after this
    // test started, however long the steps since took.
    let since = secs_now() - started;
    let contact = out.lines().nth(2).unwrap_or_default();
    let ago: u64 = contact
        .strip_prefix("last in touch with the server: ")
        .and_then(|ago| ago.strip_suffix(" s ago"))
        .and_then(|secs| secs.parse().ok())
        .unwrap_or_else(|| panic!("{out}"));
    assert!(ago <= since, "{ago} s ago, {since} s into the test: {out}");
    let expected = format!(
        "this laptop has taken over 3 trees
the server's changes are not applied to them here until they are handed back
{contact}

{}, on main
  in the tree, carry on with:
    claude --resume s6   # Fix the [2J login, 1 h ago
    claude --resume s5   # Named here, 2 h ago
    claude --resume s4   # prompt 4, 3 h ago
    claude --resume s3   # prompt 3, 4 h ago
    claude --resume s2   # prompt 2, 5 h ago
    and 1 older

{}, detached
  not fully caught up when the link dropped, so the server's last changes may be missing
  no Claude sessions on this branch

{}, detached
  not fully caught up when the link dropped, so the server's last changes may be missing
  no Claude sessions on this branch

to run the app, `keel stack up` in its tree
",
        one.display(),
        two.display(),
        three.display()
    );
    assert_eq!(out, expected);

    // How each tree stood, for handing it back.
    let record: serde_json::Value =
        serde_json::from_slice(&fs::read(takeover(&sandbox)).unwrap()).unwrap();
    let baseline = &record["trees"][tree_of(&one)]["baseline"];
    assert_eq!(baseline["head"], head.as_str());
    assert_eq!(baseline["branch"], "main");
    assert_eq!(baseline["tree"], working_tree(&sandbox, &one).as_str());
    let files = &baseline["folders"][0]["files"];
    let s6 = files
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == "s6.jsonl")
        .unwrap();
    let bytes = fs::read(folder.join("s6.jsonl")).unwrap();
    assert_eq!(s6["len"], bytes.len());
    assert_eq!(s6["hash"], blake3::hash(&bytes).to_hex().as_str());

    // The server's changes are refused, before and after a restart, which
    // tells the server which trees it no longer writes.
    for restarted in [false, true] {
        if restarted {
            drop(connect);
            connect = Connect::start(&sandbox);
            let ack = connect.hello(sandbox.dir.to_str().unwrap());
            let mut writing = ack.writing;
            writing.sort_by(|a, b| a.tree.cmp(&b.tree));
            assert_eq!(
                writing,
                [&one, &two, &three].map(|tree| Writing {
                    repo: repo.source.clone(),
                    tree: tree_of(tree),
                })
            );
        }
        // Under its own path, and under the same path spelled otherwise.
        for tree in [tree_of(&one), format!("{}/", one.display())] {
            let ack = connect.request(Request::MirrorFiles {
                repo: repo.source.clone(),
                tree,
                changes: vec![Change::File {
                    path: "README".into(),
                    data: pack(b"server\n"),
                    exec: false,
                }],
            });
            assert!(ack.error.is_some(), "{ack:?}");
        }
        // Nor is any of a bundle of its repository kept.
        let ack = connect.request(Request::MirrorPiece {
            repo: repo.source.clone(),
            offset: 0,
            data: b"# v2 git bundle\n".to_vec(),
        });
        assert!(ack.error.is_some(), "{ack:?}");
        let spool = sandbox.dir.join(".local/state/tether/mirror/spool");
        assert_eq!(fs::read_dir(&spool).unwrap().count(), 0);
        assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "edited\n");
        assert_eq!(git_head(&one), head);
    }

    // `tether mirror status` here shows them taken over, whatever the hub
    // says of them.
    let status = sandbox
        .tether(&["mirror", "status"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let Message::Request {
        id,
        request: Request::MirrorStatus,
    } = connect.next()
    else {
        panic!("expected a mirror status request");
    };
    let frame = wire::frame(&Message::Ack {
        id,
        ack: Ack {
            laptop: Some("mac".into()),
            trees: vec![TreeStatus {
                path: tree_of(&one),
                branch: Some("main".into()),
                oid: head.clone(),
                state: TreeState::InStep,
                stale: false,
                skipped: Vec::new(),
                caught_up: None,
            }],
            ..Ack::default()
        },
    });
    connect.to.write_all(&frame).unwrap();
    let status = stdout(&status.wait_with_output().unwrap());
    assert!(
        status.contains(&format!(
            "{}: on main at {}, taken over by the laptop",
            one.display(),
            &head[..10]
        )),
        "{status}"
    );

    // Taking over again keeps each baseline as it was, tells the server
    // nothing, and lists the trees again.
    fs::write(one.join("README"), "edited again\n").unwrap();
    let recorded = fs::read(takeover(&sandbox)).unwrap();
    let again = sandbox.run(&["takeover"]);
    assert!(again.status.success(), "{}", common::stderr(&again));
    let again = stdout(&again);
    assert!(
        again.starts_with("this laptop has already taken over 3 trees\n"),
        "{again}"
    );
    assert!(again.contains("claude --resume s6"), "{again}");
    assert_eq!(fs::read(takeover(&sandbox)).unwrap(), recorded);
    assert!(connect.from.try_recv().is_err());
}

#[test]
fn a_bundle_half_across_when_the_laptop_takes_over_is_not_applied_and_its_tree_is_marked_behind() {
    let (sandbox, src, mut connect) = laptop("mirror-takeover-bundle");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let ack = connect.request(Request::MirrorCaughtUp {
        repo: repo.source.clone(),
        tree: one.to_str().unwrap().into(),
    });
    assert_eq!(ack.error, None, "{ack:?}");

    // A commit on the server, whose bundle has crossed but not been
    // applied when the link drops.
    commit(&sandbox, &src, "two");
    let moved = self::head(&sandbox, &src);
    let bundle = sandbox.dir.join("server.bundle");
    git(
        &sandbox,
        &src,
        &["bundle", "create", "-q", bundle.to_str().unwrap(), "main"],
    );
    let data = fs::read(&bundle).unwrap();
    let ack = connect.request(Request::MirrorPiece {
        repo: repo.source.clone(),
        offset: 0,
        data: data.clone(),
    });
    assert_eq!(ack.error, None, "{ack:?}");

    let out = take_over(&sandbox, &mut connect);
    assert!(
        out.contains(&format!(
            "{}, on main\n  not fully caught up when the link dropped",
            one.display()
        )),
        "{out}"
    );
    let ack = connect.request(Request::Mirror {
        repo: sent(&src, &moved, vec![at(&one, Some("main"), &moved)]),
        bundle: data.len() as u64,
    });
    assert!(ack.error.is_some(), "{ack:?}");
    assert_eq!(git_head(&one), head);
}

/// A laptop that took over the tree at `~/.treehouse/app/1/app`, on main,
/// with a transcript; returns the server's repository, the tree, and the
/// commit it was at.
fn laptop_taken_over(test: &str) -> (Sandbox, PathBuf, PathBuf, Connect, String) {
    let (sandbox, src, mut connect) = laptop(test);
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s1.jsonl"), "{\"a\":1}\n").unwrap();
    take_over(&sandbox, &mut connect);
    (sandbox, src, one, connect, head)
}

/// What a laptop handing back sent the server, as the test answered it.
#[derive(Default)]
struct Sent {
    compares: Vec<Vec<Since>>,
    /// The worktree paths each compare named.
    made: Vec<Vec<String>>,
    bundle: Vec<u8>,
    returned: Vec<Request>,
    files: Vec<Change>,
    folders: Vec<Change>,
    writing: Option<Vec<Writing>>,
}

/// Runs `tether handback` with `args`, answering what its `tether
/// connect` sends the server with `answer`, which is given each compare
/// and how many came before it, until it says which trees it still
/// writes; returns whether it succeeded, what it printed, and what it sent.
fn hand_back(
    sandbox: &Sandbox,
    connect: &mut Connect,
    args: &[&str],
    answer: &mut dyn FnMut(&[Since], usize) -> Compared,
) -> (bool, String, Sent) {
    hand_back_failing(sandbox, connect, args, answer, None)
}

/// [`hand_back`], with the server refusing the return with `refuse`, when
/// given, as one that changed meanwhile does.
fn hand_back_failing(
    sandbox: &Sandbox,
    connect: &mut Connect,
    args: &[&str],
    answer: &mut dyn FnMut(&[Since], usize) -> Compared,
    refuse: Option<&str>,
) -> (bool, String, Sent) {
    let mut all = vec!["handback"];
    all.extend(args);
    let command = sandbox
        .tether(&all)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut sent = Sent::default();
    while sent.writing.is_none() {
        let Message::Request { id, request } = connect.next() else {
            panic!("expected a request of the handback");
        };
        let ack = match request {
            Request::MirrorCompare { trees, made, .. } => {
                let compared = answer(&trees, sent.compares.len());
                sent.compares.push(trees);
                sent.made.push(made);
                Ack {
                    handback: Some(Box::new(wire::Handback {
                        compared: Some(compared),
                        handed: Vec::new(),
                    })),
                    ..Ack::default()
                }
            }
            Request::MirrorPiece { offset, data, .. } => {
                assert_eq!(offset, sent.bundle.len() as u64);
                sent.bundle.extend(data);
                Ack::default()
            }
            request @ Request::MirrorReturn { .. } => {
                let Request::MirrorReturn { trees, .. } = &request else {
                    unreachable!()
                };
                let handed = trees
                    .iter()
                    .filter(|tree| tree.save)
                    .map(|tree| wire::Handed {
                        tree: tree.tree.clone(),
                        left: None,
                        saved: vec!["the server's version is kept as refs/tether/kept/x".into()],
                    })
                    .collect();
                sent.returned.push(request);
                match refuse {
                    Some(why) => Ack {
                        error: Some(why.into()),
                        ..Ack::default()
                    },
                    None => Ack {
                        handback: Some(Box::new(wire::Handback {
                            compared: None,
                            handed,
                        })),
                        ..Ack::default()
                    },
                }
            }
            Request::MirrorFiles { changes, .. } => {
                sent.files.extend(changes);
                Ack::default()
            }
            Request::MirrorFolder { changes, .. } => {
                sent.folders.extend(changes);
                Ack::default()
            }
            Request::MirrorWriting { writing } => {
                sent.writing = Some(writing);
                Ack::default()
            }
            other => panic!("the handback sent {other:?}"),
        };
        let frame = wire::frame_on(wire::BULK, &Message::Ack { id, ack });
        connect.to.write_all(&frame).unwrap();
    }
    let out = command.wait_with_output().unwrap();
    let said = format!("{}{}", stdout(&out), common::stderr(&out));
    (out.status.success(), said, sent)
}

/// The tree `since` names as the server has it: as `since` says, or, given
/// `now`, as the laptop has it now.
fn stood_as(since: &Since, now: Option<(&Sandbox, &Path)>) -> Stood {
    let mut stood = Stood {
        tree: since.tree.clone(),
        missing: None,
        busy: Vec::new(),
        head: since.head.clone(),
        branch: since.branch.clone(),
        files: since.files.clone(),
        changed: Vec::new(),
        folders: since.folders.clone(),
    };
    if let Some((sandbox, tree)) = now {
        stood.head = head(sandbox, tree);
        let branch = git(sandbox, tree, &["branch", "--show-current"]);
        stood.branch = (!branch.is_empty()).then_some(branch);
        stood.files = working_tree(sandbox, tree);
        let folder = transcripts(sandbox, tree);
        stood.folders = if folder.is_dir() {
            vec![holding(&folder)]
        } else {
            Vec::new()
        };
    }
    stood
}

/// The server's main branch at `oid`, checked out in `tree` there.
fn main_at(oid: &str, tree: &Path) -> Vec<Tip> {
    vec![Tip {
        name: "refs/heads/main".into(),
        oid: oid.into(),
        holds: false,
        checked_out: vec![tree.to_str().unwrap().into()],
    }]
}

#[test]
fn a_handback_sends_the_laptops_commits_files_and_transcripts_and_gives_the_trees_back() {
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback");
    let recorded: serde_json::Value =
        serde_json::from_slice(&fs::read(takeover(&sandbox)).unwrap()).unwrap();
    let baseline = recorded["trees"][one.to_str().unwrap()]["baseline"]["tree"]
        .as_str()
        .unwrap()
        .to_owned();
    // Work on the laptop: a commit, a draft, and a reply in the transcript.
    fs::write(one.join("README"), "laptop\n").unwrap();
    git(&sandbox, &one, &["commit", "-qam", "on the laptop"]);
    let moved = self::head(&sandbox, &one);
    fs::write(one.join("draft"), "draft\n").unwrap();
    let folder = transcripts(&sandbox, &one);
    append(&folder.join("s1.jsonl"), "{\"b\":2}\n");

    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, n| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: since
            .iter()
            .map(|since| stood_as(since, (n > 0).then_some((&sandbox, one.as_path()))))
            .collect(),
    });
    assert!(ok, "{said}");
    assert_eq!(
        said,
        format!(
            "{}: handed back\nthe server writes 1 tree again, and the mirror carries on from there\n",
            one.display()
        )
    );
    // How the tree stood at the takeover, which the server compares with.
    let since = &sent.compares[0][0];
    assert_eq!(
        (&since.head, since.branch.as_deref(), &since.files),
        (&head, Some("main"), &baseline)
    );
    assert!(since.outside.is_empty(), "{:?}", since.outside);
    assert_eq!(since.folders[0].files[0].len, 8);
    // The commit as a bundle, the branch moved from where the server has
    // it, and only the files and lines changed since.
    let file = sandbox.dir.join("from-laptop.bundle");
    fs::write(&file, &sent.bundle).unwrap();
    let heads = git(
        &sandbox,
        &src,
        &["bundle", "list-heads", file.to_str().unwrap()],
    );
    assert!(heads.contains(&moved), "{heads}");
    git(
        &sandbox,
        &src,
        &["bundle", "verify", "-q", file.to_str().unwrap()],
    );
    assert_eq!(
        sent.returned,
        [Request::MirrorReturn {
            repo: source(&src),
            made: Vec::new(),
            bundle: sent.bundle.len() as u64,
            moves: vec![Move {
                name: "refs/heads/main".into(),
                from: head.clone(),
                to: moved.clone(),
            }],
            trees: vec![Returning {
                tree: one.to_str().unwrap().into(),
                head: moved.clone(),
                branch: Some("main".into()),
                save: false,
                aside: Vec::new(),
                since: since.clone(),
                seen: stood_as(since, None),
            }],
        }]
    );
    let files: Vec<(&str, Vec<u8>)> = sent
        .files
        .iter()
        .map(|change| match change {
            Change::File { path, data, .. } => (path.as_str(), unpack(data)),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        files,
        [
            ("README", b"laptop\n".to_vec()),
            ("draft", b"draft\n".to_vec())
        ]
    );
    match sent.folders.as_slice() {
        [Change::Append { path, offset, data }] => {
            assert_eq!((path.as_str(), *offset), ("s1.jsonl", 8));
            assert_eq!(unpack(data), b"{\"b\":2}\n");
        }
        other => panic!("{other:?}"),
    }
    // The laptop writes it no longer.
    assert_eq!(sent.writing, Some(Vec::new()));
    let record: serde_json::Value =
        serde_json::from_slice(&fs::read(takeover(&sandbox)).unwrap()).unwrap();
    assert_eq!(record["trees"], serde_json::json!({}));
    let ack = connect.request(Request::MirrorFiles {
        repo: source(&src),
        tree: one.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "after".into(),
            data: pack(b"server\n"),
            exec: false,
        }],
    });
    assert_eq!(ack.error, None, "{ack:?}");
    let again = sandbox.run(&["handback"]);
    assert!(!again.status.success());
    assert!(
        common::stderr(&again).contains("this laptop has taken no trees over"),
        "{}",
        common::stderr(&again)
    );
}

#[test]
fn a_tree_busy_or_changed_on_the_server_too_stays_with_the_laptop_until_keep_laptop_says_it_wins() {
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback-conflict");
    fs::write(one.join("draft"), "laptop\n").unwrap();
    let all = vec![Writing {
        repo: source(&src),
        tree: one.to_str().unwrap().into(),
    }];

    // A process on the server still in the tree.
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: vec![Stood {
            busy: vec![Busy {
                pid: 4242,
                command: "claude --resume s1".into(),
            }],
            ..stood_as(&since[0], None)
        }],
    });
    assert!(!ok);
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: a process on the server is working in it: 4242 (claude --resume s1)",
            one.display()
        )),
        "{said}"
    );
    assert!(said.contains("1 tree is still this laptop's"), "{said}");
    assert!(sent.returned.is_empty() && sent.files.is_empty());
    assert_eq!(sent.writing.as_ref(), Some(&all));

    // Changed on the server too: its HEAD moved, a file and a transcript.
    let folder = transcripts(&sandbox, &one);
    let server = |since: &Since| {
        let mut stood = stood_as(since, None);
        stood.head = "f".repeat(40);
        stood.files = "e".repeat(40);
        stood.changed = vec!["README".into()];
        stood.folders[0].files[0].len = 99;
        stood
    };
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: vec![server(&since[0])],
    });
    assert!(!ok);
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: changed on the server too since the takeover: HEAD at ffffffffff rather than {}, README, {}; pass --keep laptop or --keep server to say which version wins",
            one.display(),
            &head[..10],
            folder.join("s1.jsonl").display()
        )),
        "{said}"
    );
    assert!(sent.returned.is_empty() && sent.files.is_empty());
    assert_eq!(sent.writing.as_ref(), Some(&all));

    // The laptop's version wins: the server saves its own first, and
    // README goes as the laptop has it, though only the server changed it.
    let (ok, said, sent) = hand_back(
        &sandbox,
        &mut connect,
        &["--keep", "laptop"],
        &mut |since, n| Compared {
            branches: main_at(&head, &one),
            made: Vec::new(),
            trees: vec![if n == 0 {
                server(&since[0])
            } else {
                stood_as(&since[0], Some((&sandbox, &one)))
            }],
        },
    );
    assert!(ok, "{said}");
    assert!(
        said.contains("  the server's version is kept as refs/tether/kept/x\n"),
        "{said}"
    );
    let Some(Request::MirrorReturn { trees, .. }) = sent.returned.first() else {
        panic!("{:?}", sent.returned);
    };
    assert!(trees[0].save);
    assert_eq!(
        trees[0].aside,
        [folder.join("s1.jsonl").to_str().unwrap().to_owned()]
    );
    let mut paths: Vec<&str> = sent.files.iter().map(changed).collect();
    paths.sort();
    assert_eq!(paths, ["README", "draft"]);
    // The server's transcript is replaced whole, as its start is not the
    // laptop's.
    assert!(
        matches!(sent.folders.as_slice(), [Change::File { path, .. }] if path == "s1.jsonl"),
        "{:?}",
        sent.folders
    );
    assert_eq!(sent.writing, Some(Vec::new()));
}

#[test]
fn keep_server_saves_the_laptops_version_and_hands_the_tree_back_sending_nothing() {
    let (sandbox, _, one, mut connect, head) = laptop_taken_over("mirror-handback-keep-server");
    fs::write(one.join("draft"), "laptop\n").unwrap();
    git(&sandbox, &one, &["add", "draft"]);
    git(&sandbox, &one, &["commit", "-qm", "on the laptop"]);
    let moved = self::head(&sandbox, &one);
    fs::write(one.join("README"), "laptop\n").unwrap();
    let folder = transcripts(&sandbox, &one);
    append(&folder.join("s1.jsonl"), "{\"laptop\":1}\n");
    let files = working_tree(&sandbox, &one);

    let (ok, said, sent) = hand_back(
        &sandbox,
        &mut connect,
        &["--keep", "server"],
        &mut |since, _| {
            let mut stood = stood_as(&since[0], None);
            stood.files = "e".repeat(40);
            Compared {
                branches: main_at(&head, &one),
                made: Vec::new(),
                trees: vec![stood],
            }
        },
    );
    assert!(ok, "{said}");
    assert!(sent.returned.is_empty() && sent.files.is_empty() && sent.bundle.is_empty());
    assert_eq!(sent.writing, Some(Vec::new()));
    // Its commit and working files, kept on its HEAD in tether's copy.
    let kept = said
        .split_whitespace()
        .find(|word| word.starts_with("refs/tether/kept/"))
        .unwrap_or_else(|| panic!("{said}"))
        .trim_end_matches(';')
        .to_owned();
    assert_eq!(
        git(&sandbox, &one, &["rev-parse", &format!("{kept}^{{tree}}")]),
        files
    );
    assert_eq!(
        git(&sandbox, &one, &["rev-parse", &format!("{kept}^")]),
        moved
    );
    // Its transcript copied aside, and gone from the folder, so the
    // server's comes back whole.
    let aside = sandbox
        .dir
        .join(".local/state/tether/kept")
        .join(kept.trim_start_matches("refs/tether/kept/"))
        .join(".claude/projects")
        .join(key(&one))
        .join("s1.jsonl");
    assert_eq!(
        fs::read_to_string(&aside).unwrap(),
        "{\"a\":1}\n{\"laptop\":1}\n"
    );
    assert!(!folder.join("s1.jsonl").exists());
    assert!(
        said.contains(&format!(
            "were copied to {}",
            aside
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .display()
        )),
        "{said}"
    );
}

#[test]
fn keep_server_removes_nothing_here_until_every_tree_lands_and_a_retry_keeps_no_second_copy() {
    let (sandbox, src, mut connect) = laptop("mirror-handback-keep-retry");
    let (one, two) = (tree(&sandbox, "1"), tree(&sandbox, "2"));
    let head = head(&sandbox, &src);
    let repo = sent(
        &src,
        &head,
        vec![at(&one, Some("main"), &head), at(&two, None, &head)],
    );
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let folder = transcripts(&sandbox, &one);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s1.jsonl"), "{\"a\":1}\n").unwrap();
    take_over(&sandbox, &mut connect);
    // One changed on both, whose server version wins; two changed only
    // here, which the server first refuses.
    append(&folder.join("s1.jsonl"), "{\"laptop\":1}\n");
    fs::write(two.join("draft"), "laptop\n").unwrap();
    let mut answer = |since: &[Since], n: usize| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: since
            .iter()
            .map(|since| {
                if since.tree == one.to_str().unwrap() {
                    let mut stood = stood_as(since, None);
                    stood.files = "e".repeat(40);
                    stood
                } else {
                    stood_as(since, (n > 0).then_some((&sandbox, two.as_path())))
                }
            })
            .collect(),
    };
    let kept = |sandbox: &Sandbox| {
        git(
            sandbox,
            &one,
            &["for-each-ref", "--format=%(refname)", "refs/tether/kept/"],
        )
    };

    let (ok, said, _) = hand_back_failing(
        &sandbox,
        &mut connect,
        &["--keep", "server"],
        &mut answer,
        Some("it changed on the server"),
    );
    assert!(!ok, "{said}");
    // Saved, but still here, as the server is not the writer of one yet.
    let first = kept(&sandbox);
    assert!(first.starts_with("refs/tether/kept/"), "{first}");
    assert_eq!(
        fs::read_to_string(folder.join("s1.jsonl")).unwrap(),
        "{\"a\":1}\n{\"laptop\":1}\n"
    );

    let (ok, said, sent) = hand_back_failing(
        &sandbox,
        &mut connect,
        &["--keep", "server"],
        &mut answer,
        None,
    );
    assert!(ok, "{said}");
    assert_eq!(sent.writing, Some(Vec::new()));
    assert!(!folder.join("s1.jsonl").exists());
    // The same copy kept, not a second.
    assert_eq!(kept(&sandbox), first);
    let aside = sandbox
        .dir
        .join(".local/state/tether/kept")
        .join(first.trim_start_matches("refs/tether/kept/"))
        .join(".claude/projects")
        .join(key(&one))
        .join("s1.jsonl");
    assert_eq!(
        fs::read_to_string(&aside).unwrap(),
        "{\"a\":1}\n{\"laptop\":1}\n"
    );
}

#[test]
fn a_handback_needs_a_linked_tether_connect_and_makes_no_branch_made_on_the_laptop_while_its_tree_stays()
 {
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback-left");
    git(&sandbox, &one, &["switch", "-q", "-c", "made-here"]);
    commit(&sandbox, &one, "on the laptop");
    // The tree is busy on the server, so it stays, and the branch made on
    // it waits with it: nothing is sent, as the server would hold a branch
    // the laptop still writes.
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: since
            .iter()
            .map(|since| Stood {
                busy: vec![Busy {
                    pid: 4242,
                    command: "vim notes".into(),
                }],
                ..stood_as(since, None)
            })
            .collect(),
    });
    assert!(!ok);
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: a process on the server is working in it: 4242 (vim notes); stop it and run tether handback again",
            one.display()
        )),
        "{said}"
    );
    assert!(sent.returned.is_empty(), "{:?}", sent.returned);
    assert!(sent.bundle.is_empty());
    assert_eq!(
        sent.writing,
        Some(vec![Writing {
            repo: source(&src),
            tree: one.to_str().unwrap().into(),
        }])
    );

    drop(connect);
    let out = sandbox.run(&["handback"]);
    assert!(!out.status.success());
    assert!(
        common::stderr(&out).contains("tether connect is not running on this laptop"),
        "{}",
        common::stderr(&out)
    );

    // Running, but the server does not answer, so it is not linked: the
    // handback fails rather than linking on its own, and the tree stays
    // taken over.
    sandbox.fake("ssh", "exit 255");
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut unlinked = sandbox
        .tether(&["connect", "--foreground", "devbox"])
        .env("TETHER_PORT", port.to_string())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let said = loop {
        let out = sandbox.run(&["handback"]);
        assert!(!out.status.success());
        let said = common::stderr(&out);
        if !said.contains("tether connect is not running on this laptop") {
            break said;
        }
        assert!(Instant::now() < deadline, "{said}");
        thread::sleep(Duration::from_millis(50));
    };
    unlinked.kill().unwrap();
    unlinked.wait().unwrap();
    assert!(
        said.contains("tether connect is not connected to the server, and handing back needs it"),
        "{said}"
    );
    let record: serde_json::Value =
        serde_json::from_slice(&fs::read(takeover(&sandbox)).unwrap()).unwrap();
    assert!(
        record["trees"].get(one.to_str().unwrap()).is_some(),
        "{record}"
    );
}

#[test]
fn a_tree_made_on_the_laptop_waits_while_its_path_is_taken_then_lands_with_its_branch_and_files() {
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback-made-laptop");
    // During the takeover: a tree made on a branch made, with a commit, a
    // draft and a conversation.
    let two = tree(&sandbox, "2");
    let path: String = two.to_str().unwrap().into();
    git(
        &sandbox,
        &one,
        &["worktree", "add", "-q", "-b", "made-here", &path],
    );
    fs::write(two.join("notes"), "laptop\n").unwrap();
    git(&sandbox, &two, &["add", "notes"]);
    git(&sandbox, &two, &["commit", "-q", "-m", "on the laptop"]);
    let made = self::head(&sandbox, &two);
    fs::write(two.join("draft"), "draft\n").unwrap();
    let folder = transcripts(&sandbox, &two);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("s2.jsonl"), "{\"c\":3}\n").unwrap();

    // Its path is taken on the server: it stays, and so does the tree
    // taken over of its repository, and nothing is sent.
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        trees: since.iter().map(|since| stood_as(since, None)).collect(),
        made: vec![Place {
            tree: path.clone(),
            taken: Some("a folder with files in it is there".into()),
        }],
    });
    assert!(!ok, "{said}");
    assert!(
        said.contains(&format!(
            "{path}: still this laptop's: made on this laptop, but the server's {path} is taken: a folder with files in it is there; it stays with this laptop, as does the rest of its repository, until that is cleared"
        )),
        "{said}"
    );
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: its repository has the tree at {path}, branch made-here made on this laptop, which go to the server only with every tree of it, and {path} stays: made on this laptop",
            one.display()
        )),
        "{said}"
    );
    let mut named = sent.made[0].clone();
    named.sort();
    assert_eq!(named, [one.to_str().unwrap().to_owned(), path.clone()]);
    assert!(sent.returned.is_empty(), "{:?}", sent.returned);
    assert_eq!(
        sent.writing,
        Some(vec![Writing {
            repo: source(&src),
            tree: one.to_str().unwrap().into(),
        }])
    );

    // Once the path is free, the next handback makes the tree and its
    // branch on the server, with the files that differ from its HEAD and
    // its transcript whole, and gives both trees back.
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, n| Compared {
        branches: main_at(&head, &one),
        trees: since
            .iter()
            .map(|since| stood_as(since, (n > 0).then_some((&sandbox, Path::new(&since.tree)))))
            .collect(),
        made: if n == 0 {
            vec![Place {
                tree: path.clone(),
                taken: None,
            }]
        } else {
            Vec::new()
        },
    });
    assert!(ok, "{said}");
    assert_eq!(
        said,
        format!(
            "{}: handed back\n{path}: handed back\n  made on the server as a plain git worktree, which treehouse has not provisioned: its ignored files, such as .env and dependencies, are not there\nthe server writes 2 trees again, and the mirror carries on from there\n",
            one.display()
        )
    );
    assert_eq!(
        sent.returned,
        [Request::MirrorReturn {
            repo: source(&src),
            bundle: sent.bundle.len() as u64,
            moves: vec![Move {
                name: "refs/heads/made-here".into(),
                from: "0".repeat(40),
                to: made.clone(),
            }],
            trees: Vec::new(),
            made: vec![Made {
                tree: path.clone(),
                head: made.clone(),
                branch: Some("made-here".into()),
            }],
        }]
    );
    let file = sandbox.dir.join("from-laptop.bundle");
    fs::write(&file, &sent.bundle).unwrap();
    let heads = git(
        &sandbox,
        &src,
        &["bundle", "list-heads", file.to_str().unwrap()],
    );
    assert!(heads.contains(&made), "{heads}");
    match sent.files.as_slice() {
        [Change::File { path, data, .. }] => {
            assert_eq!(
                (path.as_str(), unpack(data)),
                ("draft", b"draft\n".to_vec())
            );
        }
        other => panic!("{other:?}"),
    }
    match sent.folders.as_slice() {
        [Change::File { path, data, .. }] => {
            assert_eq!(
                (path.as_str(), unpack(data)),
                ("s2.jsonl", b"{\"c\":3}\n".to_vec())
            );
        }
        other => panic!("{other:?}"),
    }
    // Checked once landed as it stood when it was sent, which it was
    // recorded as, so a handback cut off after it landed finds it there.
    assert_eq!(sent.compares[1].len(), 1);
    assert_eq!(
        (&sent.compares[1][0].tree, &sent.compares[1][0].head),
        (&path, &made)
    );
    assert_eq!(sent.writing, Some(Vec::new()));
    let record: serde_json::Value =
        serde_json::from_slice(&fs::read(takeover(&sandbox)).unwrap()).unwrap();
    assert_eq!(record["trees"], serde_json::json!({}));
}

#[test]
fn a_tree_made_on_the_laptop_at_a_path_that_is_not_utf8_keeps_its_repository_on_the_laptop() {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback-not-utf8");
    let mut bytes = sandbox
        .dir
        .join(".treehouse/app")
        .into_os_string()
        .into_vec();
    bytes.extend(b"/\xff/app");
    let odd = PathBuf::from(std::ffi::OsStr::from_bytes(&bytes));
    let out = Command::new("git")
        .arg("-C")
        .arg(&one)
        .args(["worktree", "add", "-q", "--detach"])
        .arg(&odd)
        .env("HOME", &sandbox.dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", common::stderr(&out));
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        trees: since.iter().map(|since| stood_as(since, None)).collect(),
        made: Vec::new(),
    });
    assert!(!ok, "{said}");
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: its repository has work on this laptop that handback cannot carry: the tree at {}, whose path is not UTF-8; it stays with this laptop",
            one.display(),
            odd.display()
        )),
        "{said}"
    );
    assert!(sent.returned.is_empty(), "{:?}", sent.returned);
    assert_eq!(
        sent.writing,
        Some(vec![Writing {
            repo: source(&src),
            tree: one.to_str().unwrap().into(),
        }])
    );
    assert!(odd.is_dir());
}

#[test]
fn a_tree_taken_over_that_the_server_removed_meanwhile_is_made_there_again_and_named() {
    let (sandbox, _, one, mut connect, head) = laptop_taken_over("mirror-handback-again");
    let path: String = one.to_str().unwrap().into();
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, n| Compared {
        branches: vec![Tip {
            name: "refs/heads/main".into(),
            oid: head.clone(),
            holds: true,
            checked_out: Vec::new(),
        }],
        trees: since
            .iter()
            .map(|since| {
                if n == 0 {
                    Stood {
                        missing: Some(
                            "the server has no such tree under its mirror roots now".into(),
                        ),
                        ..stood_as(since, None)
                    }
                } else {
                    stood_as(since, Some((&sandbox, one.as_path())))
                }
            })
            .collect(),
        made: if n == 0 {
            vec![Place {
                tree: path.clone(),
                taken: None,
            }]
        } else {
            Vec::new()
        },
    });
    assert!(ok, "{said}");
    assert_eq!(
        said,
        format!(
            "{path}: handed back\n  the server no longer had it, so it was made there again as a plain git worktree, which treehouse has not provisioned: its ignored files, such as .env and dependencies, are not there\nthe server writes 1 tree again, and the mirror carries on from there\n"
        )
    );
    let Some(Request::MirrorReturn { trees, made, .. }) = sent.returned.first() else {
        panic!("{:?}", sent.returned);
    };
    assert!(trees.is_empty(), "{trees:?}");
    assert_eq!(
        made,
        &[Made {
            tree: path.clone(),
            head: head.clone(),
            branch: Some("main".into()),
        }]
    );
    // Its transcript goes whole, as the server's folder may hold anything.
    match sent.folders.as_slice() {
        [Change::File { path, .. }] => assert_eq!(path, "s1.jsonl"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_tree_made_on_the_laptop_whose_return_is_cut_off_is_handed_back_next_time_as_one_taken_over() {
    let (sandbox, _, one, mut connect, head) = laptop_taken_over("mirror-handback-made-cut");
    let two = tree(&sandbox, "2");
    let path: String = two.to_str().unwrap().into();
    git(
        &sandbox,
        &one,
        &["worktree", "add", "-q", "--detach", &path],
    );

    // The return goes, detached at the laptop's commit, and its answer
    // never comes back, as when the link drops once the server made it.
    let (ok, said, sent) = hand_back_failing(
        &sandbox,
        &mut connect,
        &[],
        &mut |since, _| Compared {
            branches: main_at(&head, &one),
            trees: since.iter().map(|since| stood_as(since, None)).collect(),
            made: vec![Place {
                tree: path.clone(),
                taken: None,
            }],
        },
        Some("the link to the server dropped"),
    );
    assert!(!ok, "{said}");
    let Some(Request::MirrorReturn { made, .. }) = sent.returned.first() else {
        panic!("{:?}", sent.returned);
    };
    assert_eq!(
        made,
        &[Made {
            tree: path.clone(),
            head: head.clone(),
            branch: None,
        }]
    );

    // The server has it now, so names it as no tree it lacks; the laptop
    // hands it back as any tree it took over, as it stood when sent.
    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, n| Compared {
        branches: main_at(&head, &one),
        trees: since
            .iter()
            .map(|since| stood_as(since, (n > 0).then_some((&sandbox, Path::new(&since.tree)))))
            .collect(),
        made: Vec::new(),
    });
    assert!(ok, "{said}");
    assert_eq!(
        said,
        format!(
            "{}: handed back\n{path}: handed back\nthe server writes 2 trees again, and the mirror carries on from there\n",
            one.display()
        )
    );
    let mut compared: Vec<&str> = sent.compares[0]
        .iter()
        .map(|since| since.tree.as_str())
        .collect();
    compared.sort_unstable();
    assert_eq!(compared, [one.to_str().unwrap(), path.as_str()]);
    assert!(sent.returned.is_empty(), "{:?}", sent.returned);
}

#[test]
fn a_file_too_large_to_cross_keeps_its_tree_on_the_laptop_and_is_named() {
    let (sandbox, src, one, mut connect, head) = laptop_taken_over("mirror-handback-large");
    // Random, so it cannot compress under the cap.
    let mut noise = Vec::new();
    fs::File::open("/dev/urandom")
        .unwrap()
        .take(33 * 1024 * 1024)
        .read_to_end(&mut noise)
        .unwrap();
    fs::write(one.join("big.bin"), &noise).unwrap();
    fs::write(one.join("small"), "small\n").unwrap();

    let (ok, said, sent) = hand_back(&sandbox, &mut connect, &[], &mut |since, _| Compared {
        branches: main_at(&head, &one),
        made: Vec::new(),
        trees: vec![stood_as(&since[0], None)],
    });
    assert!(!ok, "{said}");
    assert!(
        said.contains(&format!(
            "{}: still this laptop's: did not land on the server: big.bin is over 32 MiB compressed, which the mirror does not carry",
            one.display()
        )),
        "{said}"
    );
    // Nothing of the tree is sent, not even its small file, and the
    // laptop still writes it.
    assert!(sent.returned.is_empty() && sent.files.is_empty(), "{said}");
    assert_eq!(
        sent.writing,
        Some(vec![Writing {
            repo: source(&src),
            tree: one.to_str().unwrap().into(),
        }])
    );
}

#[test]
fn a_takeover_with_the_server_reachable_warns_and_takes_nothing_over_without_force() {
    let (sandbox, src, mut connect) = laptop("mirror-takeover-reachable");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    let refused = |sandbox: &Sandbox, why: &str| {
        let out = sandbox.run(&["takeover"]);
        assert!(!out.status.success());
        let said = common::stderr(&out);
        assert!(said.contains("the server is still reachable: "), "{said}");
        assert!(said.contains(why), "{said}");
        assert!(said.contains("Pass --force"), "{said}");
        assert!(!takeover(sandbox).exists());
    };

    // The server answers ssh.
    sandbox.fake("ssh", "exit 0");
    refused(&sandbox, "devbox answers ssh");
    // Asked of the configured host, never waiting on a prompt; how
    // long it waits is the stalled probe's test.
    let probe = sandbox.calls("ssh");
    let asked = probe.lines().last().unwrap_or_default();
    assert!(
        asked.ends_with(" devbox true") && asked.contains("-o BatchMode=yes"),
        "{probe}"
    );

    // tether connect says it is connected, so ssh is not asked.
    let state = sandbox.dir.join("run/tether-connect.json");
    let running = fs::read_to_string(&state).unwrap();
    let mut connected: serde_json::Value = serde_json::from_str(&running).unwrap();
    connected["pid"] = std::process::id().into();
    connected["connected_since"] = 1.into();
    fs::write(&state, connected.to_string()).unwrap();
    refused(&sandbox, "tether connect is connected to devbox");
    assert_eq!(sandbox.calls("ssh"), probe);
    fs::write(&state, running).unwrap();

    // The server does not answer, as when it or this laptop is offline.
    sandbox.fake("ssh", "exit 255");
    take_over_with(&sandbox, &mut connect, &["takeover"]);
    assert!(takeover(&sandbox).exists());

    // With --force, the server is not asked.
    fs::remove_file(takeover(&sandbox)).unwrap();
    sandbox.fake("ssh", "exit 0");
    let asked = sandbox.calls("ssh");
    take_over(&sandbox, &mut connect);
    assert_eq!(sandbox.calls("ssh"), asked);
}

/// The lock the laptop's mirror writes and `tether takeover` take turns on.
fn takeover_lock(sandbox: &Sandbox) -> fs::File {
    let path = sandbox.dir.join(".local/state/tether/mirror/takeover.lock");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .unwrap()
}

#[test]
fn a_takeover_waits_for_a_write_under_way_and_a_write_waits_for_a_takeover() {
    let (sandbox, src, mut connect) = laptop("mirror-takeover-turns");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");

    // While a takeover holds the lock, a write waits for it to finish.
    let held = takeover_lock(&sandbox);
    held.lock().unwrap();
    let id = connect.id;
    connect.id += 1;
    let request = Request::MirrorFiles {
        repo: repo.source.clone(),
        tree: one.to_str().unwrap().into(),
        changes: vec![Change::File {
            path: "README".into(),
            data: pack(b"server\n"),
            exec: false,
        }],
    };
    let frame = wire::frame_on(wire::BULK, &Message::Request { id, request });
    connect.to.write_all(&frame).unwrap();
    assert!(
        connect.from.recv_timeout(Duration::from_secs(1)).is_err(),
        "the write did not wait for the takeover"
    );
    drop(held);
    match connect.next() {
        Message::Ack { id: acked, ack } if acked == id => assert_eq!(ack.error, None, "{ack:?}"),
        other => panic!("expected the ack to {id}, got {other:?}"),
    }
    assert_eq!(fs::read_to_string(one.join("README")).unwrap(), "server\n");

    // While a write holds it, a takeover waits before it records anything.
    let held = takeover_lock(&sandbox);
    held.lock_shared().unwrap();
    let takeover_run = sandbox
        .tether(&["takeover", "--force"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_secs(1));
    assert!(
        !takeover(&sandbox).exists(),
        "the takeover did not wait for the write"
    );
    drop(held);
    let Message::Request {
        id,
        request: Request::MirrorWriting { .. },
    } = connect.next()
    else {
        panic!("expected the trees the laptop writes now");
    };
    let frame = wire::frame_on(
        wire::BULK,
        &Message::Ack {
            id,
            ack: Ack::default(),
        },
    );
    connect.to.write_all(&frame).unwrap();
    let out = takeover_run.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", common::stderr(&out));
    assert!(takeover(&sandbox).exists());
}

#[test]
fn a_path_taken_over_is_not_filled_with_another_repositorys_tree_even_once_emptied() {
    let (sandbox, src, mut connect) = laptop("mirror-takeover-place");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    take_over(&sandbox, &mut connect);

    // The tree removed here, and another repository on the server with a
    // tree at its path.
    fs::remove_dir_all(&one).unwrap();
    let lib = sandbox.dir.join("src/lib");
    fs::create_dir_all(&lib).unwrap();
    git(&sandbox, &lib, &["init", "-q", "-b", "main"]);
    commit(&sandbox, &lib, "one");
    let lib_head = self::head(&sandbox, &lib);
    let other = sent(&lib, &lib_head, vec![at(&one, Some("main"), &lib_head)]);
    let ack = connect.mirror(&sandbox, &lib, &other, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    assert!(
        matches!(
            ack.trees.as_slice(),
            [TreeStatus {
                state: TreeState::Refused(_),
                ..
            }]
        ),
        "{ack:?}"
    );
    assert!(!one.exists());
}

#[test]
fn a_takeover_whose_ssh_probe_stalls_counts_the_server_as_down_within_seconds() {
    let (sandbox, src, mut connect) = laptop("mirror-takeover-stall");
    let one = tree(&sandbox, "1");
    let head = head(&sandbox, &src);
    let repo = sent(&src, &head, vec![at(&one, Some("main"), &head)]);
    let ack = connect.mirror(&sandbox, &src, &repo, &["main"]);
    assert_eq!(ack.error, None, "{ack:?}");
    // A server that took the connection and then never answered.
    sandbox.fake("ssh", "exec sleep 30");
    let started = Instant::now();
    take_over_with(&sandbox, &mut connect, &["takeover"]);
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert!(takeover(&sandbox).exists());
}
