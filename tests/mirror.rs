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
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{
    self, Ack, Change, Have, Held, Holding, Kept, Kind, Length, Manifest, Message, Outside, Ref,
    Remote, Repo, Request, Tree, TreeState, TreeStatus, Upstream, Writing,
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
        let read = Arc::new(AtomicU64::new(0));
        let mut link = Link {
            out: stdout,
            per_ms,
            read: Arc::clone(&read),
        };
        thread::spawn(move || {
            let mut reader = wire::Reader::default();
            while let Some(message) = reader.read(&mut link) {
                if let Message::Request { id, request } = message {
                    let _ = requests.send((id, request));
                }
            }
        });
        Laptop {
            relay,
            to_relay,
            from_relay,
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

    /// The laptop's next message.
    fn next(&self) -> Message {
        self.from
            .recv_timeout(Duration::from_secs(30))
            .expect("the laptop sent nothing within 30 s")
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
