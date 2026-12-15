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
    self, Ack, Change, Have, Message, Ref, Remote, Repo, Request, Tree, TreeState, TreeStatus,
    Upstream,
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
            read,
        }
    }

    fn next(&self, within: Duration) -> (u64, Request) {
        self.from_relay
            .recv_timeout(within)
            .expect("no request reached the laptop")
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
    laptop.hello(&sandbox, None);
    commit(&sandbox, &one, "two");
    assert!(
        laptop
            .from_relay
            .recv_timeout(Duration::from_secs(1))
            .is_err(),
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
        laptop
            .from_relay
            .recv_timeout(Duration::from_secs(1))
            .is_err(),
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
        Change::File { path, .. } | Change::Link { path, .. } | Change::Removed { path } => path,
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
    fn hears_nothing(&self, within: Duration) -> bool {
        self.from_relay.recv_timeout(within).is_err()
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
fn a_file_too_large_or_a_gitignore_change_is_named_in_mirror_status() {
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
    assert!(laptop.hears_nothing(Duration::from_millis(500)));
    assert!(!status.contains("may be missing"), "{status}");

    // A folder git ignored until now may hold files the laptop lacks.
    fs::write(one.join(".gitignore"), "").unwrap();
    laptop.file(&one, ".gitignore", Duration::from_secs(2));
    let status = stdout(&sandbox.run(&["mirror", "status"]));
    assert!(
        status.contains(
            ", in step; some files saved on the server may be missing from the laptop until a catch-up"
        ),
        "{status}"
    );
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
        let Ok((id, request)) = laptop.from_relay.recv_timeout(Duration::from_millis(100)) else {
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
fn a_batch_the_laptop_could_not_write_marks_its_tree_in_mirror_status() {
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
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut status = String::new();
    while !status.contains("may be missing from the laptop") {
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(100));
        status = stdout(&sandbox.run(&["mirror", "status"]));
    }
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
            let Ok((id, request)) = laptop.from_relay.recv_timeout(Duration::from_secs(15)) else {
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
            "mirror: on, 1 tree\n  {}: on main at {}, 2 commits behind\n",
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
    fs::write(sandbox.dir.join(".local/state/tether/mirror/writer"), "").unwrap();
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
