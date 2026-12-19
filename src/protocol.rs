//! The requests and answers that cross the link between the server's relay
//! and the laptop, in either direction, and the hub's socket on the server.
//!
//! A server command sends the hub a [`Request`] over the hub's socket, as one
//! JSON line, and gets an [`Ack`] line back. The hub passes the request to the
//! newest laptop's relay, which forwards it over the link ([`crate::link`])
//! and passes the laptop's ack back.
//!
//! The link encodes them with postcard, which writes neither field names nor
//! tags, so these types keep serde's default layout: no internal tags, no
//! flattened or skipped fields, none of which postcard can read back. A field
//! is added at the end, with [`crate::link::VERSION`] raised.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::link::Stream;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Request {
    /// Open a URL in the laptop's tether browser.
    Open { url: String },
    /// Show a desktop notification on the laptop.
    Notify { text: String },
    /// Who is connected; answered by the hub itself.
    Status,
    /// Answered at once, so `bench` can time a round trip.
    Ping,
    /// The laptop's CPU time so far, to which the relay adds its own and the
    /// bytes it has carried, and the hub its own CPU time, so `bench` can
    /// measure them over a window.
    Usage,
    /// Something copied on a laptop: sent by that laptop to the hub, which
    /// keeps the newest and sends it on to every other laptop. Shared, so
    /// the hub sends one item to every laptop without a copy for each.
    Clipboard { clip: Arc<Clip> },
    /// The bytes of an image a laptop copied, sent to the hub when it
    /// answers a [`Request::Clipboard`] with [`Ack::missing`].
    Image { hash: Hash, data: Blob },
    /// The bytes of an image the hub holds, which a laptop asks for only
    /// when something there pastes it.
    Fetch { hash: Hash },
    /// A screenshot taken on a laptop, for the hub to save in
    /// `~/Screenshots`, answered with [`Ack::missing`] when the hub does not
    /// hold its bytes yet, as a clip's image is.
    Screenshot { image: Image },
    /// Asks the laptop for [`crate::bench::SAMPLE`] bytes on the bulk
    /// stream, so `bench` can time a screenshot-sized transfer.
    Sample,
    /// Sent by the hub to a laptop as it joins, with the server's home:
    /// answered with [`Ack::holding`] when the mirror is on there, and with
    /// an error when the laptop's home differs, since every mirrored path
    /// must be the same on both.
    MirrorHello { home: String },
    /// A piece of a repository's bundle, written at `offset` into the
    /// laptop's spool for `repo`, the server's git directory; the first
    /// starts it afresh. A bundle crosses in pieces, as a repository's
    /// first copy is far over [`crate::link::MAX_MESSAGE`]. A laptop
    /// handing trees back sends the hub its own commits the same way.
    MirrorPiece {
        repo: String,
        offset: u64,
        data: Blob,
    },
    /// A repository as it is on the server, which the laptop makes its copy
    /// match, after unbundling the `bundle` bytes of pieces spooled before
    /// it, if any; answered with [`Ack::trees`].
    Mirror { repo: Repo, bundle: u64 },
    /// How far behind each mirrored tree is, answered by the hub, for
    /// `tether mirror status` on either machine.
    MirrorStatus,
    /// Files saved or removed in the tree at `tree` on the server, a
    /// worktree of the repository whose git directory is `repo`, which the
    /// laptop makes its copy of the tree match. A burst of saves goes as
    /// one, and a large one in several, each far under
    /// [`crate::link::MAX_MESSAGE`]. A laptop handing the tree back sends
    /// the hub its own files the same way, which the hub holds until
    /// [`Request::MirrorReturn`] writes them in.
    MirrorFiles {
        repo: String,
        tree: String,
        changes: Vec<Change>,
    },
    /// Answered by the hub once a laptop with the mirror on holds the file
    /// at `path` with the BLAKE3 `hash` of its bytes, or after
    /// [`Request::timeout`], so `bench` can time a save reaching a laptop.
    MirrorProbe { path: String, hash: Hash },
    /// Files written or removed in `folder` on the server, a folder of the
    /// tree at `tree`'s own outside it, such as its Claude transcripts or
    /// its keel run, which the laptop makes its copy match while it holds
    /// the tree as a worktree of the copy of `repo`. A folder is named
    /// after its tree, so the laptop writes only into one named after a
    /// tree it holds; answered with [`Ack::lengths`]. A laptop handing the
    /// tree back sends the hub its own changes the same way, which the hub
    /// holds until [`Request::MirrorReturn`] writes them in.
    MirrorFolder {
        repo: String,
        tree: String,
        folder: String,
        changes: Vec<Change>,
    },
    /// Asks what the laptop's copy of the tree at `tree`, a worktree of the
    /// copy of `repo`, holds that git on the server cannot tell: its HEAD,
    /// each file it holds outside HEAD, and each file in its folders.
    /// Answered with [`Ack::manifest`], so the hub sends only what differs,
    /// on every join and whenever the tree's files may have gone unseen.
    MirrorManifest { repo: String, tree: String },
    /// Sent once the laptop's copy of the tree at `tree` holds what the
    /// server's does, after a [`Request::MirrorManifest`], so it records
    /// when for `tether mirror status`.
    MirrorCaughtUp { repo: String, tree: String },
    /// A repository the laptop holds a copy of that the server no longer
    /// has a tree of under its roots, so the laptop removes the copy and
    /// its trees, unless it is in charge.
    MirrorGone { repo: String },
    /// Sent by a laptop to the hub when it takes trees over while linked,
    /// naming every tree it writes now, as its hello would, so the hub
    /// stops sending them at once rather than at the next join.
    MirrorWriting { writing: Vec<Writing> },
    /// Sent by a laptop handing back trees of the repository whose git
    /// directory on the server is `repo`: its branches, how each of `trees`
    /// stood when it was taken over, and the path of every worktree of its
    /// copy, `made`. Answered with [`Ack::compared`], how the server's
    /// branches and trees stand now, from which the laptop tells which side
    /// changed each, and whether each of `made` the server lacks is free
    /// there; and sent again once its changes are across, to check they
    /// landed.
    MirrorCompare {
        repo: String,
        branches: Vec<Ref>,
        trees: Vec<Since>,
        made: Vec<String>,
    },
    /// Sent by a laptop handing back trees of `repo`, once a bundle of the
    /// commits the server lacks, `bundle` bytes long, is spooled there by
    /// [`Request::MirrorPiece`]s, and the trees' files are held there by
    /// [`Request::MirrorFiles`] and [`Request::MirrorFolder`]: the hub
    /// moves or makes each branch in `moves`, puts each of `trees` on its
    /// branch and commit, makes each of `made` as a worktree, and writes
    /// the files held for each, having first saved the server's own state
    /// of each the laptop's version wins over. Until then nothing in the
    /// trees changes, so a handback cut off part way leaves the server as
    /// it was, and a tree or branch made by one that fails part way is
    /// removed again. Answered with [`Handback::handed`], saying where what
    /// was saved went.
    MirrorReturn {
        repo: String,
        bundle: u64,
        moves: Vec<Move>,
        trees: Vec<Returning>,
        made: Vec<Made>,
    },
    /// `tether handback`, asked of the `tether connect` running on the
    /// laptop on its socket, which hands every tree taken over back to the
    /// server over its link; never sent over the link itself. `keep` says
    /// which side's version of a tree changed on both wins. Answered with
    /// [`Handback::handed`].
    MirrorHandback { keep: Option<Keep> },
}

/// A BLAKE3 hash, which names an image's bytes wherever they are kept.
pub type Hash = [u8; 32];

impl Request {
    /// How long the side that sends it waits for the other's ack. A request
    /// that moves more data, or that a person waits on less, can take longer
    /// without holding up the rest.
    pub fn timeout(&self) -> Duration {
        match self {
            // Launching a browser or a notifier is quick, and a caller such
            // as `$BROWSER` falls back when it fails.
            Request::Open { .. } | Request::Notify { .. } | Request::Usage | Request::Status => {
                Duration::from_secs(2)
            }
            // A round trip's budget is 100 ms, so a second means the link is stuck.
            Request::Ping => Duration::from_secs(1),
            // Nobody waits on it, and a long text on a slow link takes a while.
            Request::Clipboard { .. } => Duration::from_secs(30),
            // Up to 64 MiB, which takes a minute at 1 MB/s.
            Request::Image { .. } | Request::Fetch { .. } => Duration::from_secs(120),
            // Its bytes are already on the server; saving them is quick.
            Request::Screenshot { .. } => Duration::from_secs(10),
            // Its budget is a second, but bench reports how long it took
            // rather than that it did not answer.
            Request::Sample => Duration::from_secs(10),
            // Reads the tips of every repository the laptop holds.
            Request::MirrorHello { .. } => Duration::from_secs(30),
            // Up to a piece's 16 MiB, at a slow link's 1 MB/s.
            Request::MirrorPiece { .. } => Duration::from_secs(120),
            // A repository's first copy checks out each of its trees, which
            // for a large one takes minutes.
            Request::Mirror { .. } => Duration::from_secs(600),
            // Counts the commits each tree is behind, with git.
            Request::MirrorStatus => Duration::from_secs(10),
            // Up to a file's 32 MiB, at a slow link's 1 MB/s.
            Request::MirrorFiles { .. } | Request::MirrorFolder { .. } => Duration::from_secs(120),
            // A save's budget is 2 s; this long means it is not coming.
            Request::MirrorProbe { .. } => Duration::from_secs(5),
            // git reads every file of a large tree the first time after its
            // index was reset, and each file listed is hashed.
            Request::MirrorManifest { .. } => Duration::from_secs(120),
            // Records a time.
            Request::MirrorCaughtUp { .. } => Duration::from_secs(10),
            // Removes the files of each of the copy's trees.
            Request::MirrorGone { .. } => Duration::from_secs(60),
            // Records a list, and once the laptop hands trees back, starts
            // sending them again on threads of their own.
            Request::MirrorWriting { .. } => Duration::from_secs(10),
            // git reads every file of each tree, as a catch-up does, and
            // for a tree changed on the server builds how it stood.
            Request::MirrorCompare { .. } => Duration::from_secs(600),
            // Unbundles the laptop's commits, reads each tree's files to see
            // it stands as compared or to save it, and writes the files
            // held for it.
            Request::MirrorReturn { .. } => Duration::from_secs(600),
            // Every tree taken over crosses whole in it, each request of it
            // with a timeout of its own, so this only bounds how long the
            // command waits on a `tether connect` that stopped answering.
            Request::MirrorHandback { .. } => Duration::from_secs(4 * 60 * 60),
        }
    }

    /// The stream it and its ack travel on, so a long copied text never
    /// holds up a tab to open, nor an image a text.
    pub fn stream(&self) -> Stream {
        match self {
            Request::Clipboard { .. } | Request::Screenshot { .. } => Stream::Clipboard,
            Request::Image { .. }
            | Request::Fetch { .. }
            | Request::Sample
            | Request::MirrorHello { .. }
            | Request::MirrorPiece { .. }
            | Request::Mirror { .. }
            | Request::MirrorFiles { .. }
            | Request::MirrorFolder { .. }
            | Request::MirrorManifest { .. }
            | Request::MirrorCaughtUp { .. }
            | Request::MirrorGone { .. }
            | Request::MirrorWriting { .. }
            | Request::MirrorCompare { .. }
            | Request::MirrorReturn { .. }
            | Request::MirrorHandback { .. } => Stream::Bulk,
            _ => Stream::Control,
        }
    }

    /// Whether it is one of `bench`'s own requests, which the link leaves out
    /// of the bytes it counts, so they do not count as the traffic they
    /// measure.
    pub fn is_bench(&self) -> bool {
        matches!(self, Request::Ping | Request::Usage | Request::Sample)
    }

    /// Whether it is the mirror's, whose bytes and CPU `bench` counts apart
    /// from the idle link's, so an agent at work does not fail that budget.
    pub fn is_mirror(&self) -> bool {
        matches!(
            self,
            Request::MirrorHello { .. }
                | Request::MirrorPiece { .. }
                | Request::Mirror { .. }
                | Request::MirrorStatus
                | Request::MirrorFiles { .. }
                | Request::MirrorProbe { .. }
                | Request::MirrorFolder { .. }
                | Request::MirrorManifest { .. }
                | Request::MirrorCaughtUp { .. }
                | Request::MirrorGone { .. }
                | Request::MirrorWriting { .. }
                | Request::MirrorCompare { .. }
                | Request::MirrorReturn { .. }
                | Request::MirrorHandback { .. }
        )
    }
}

/// One change to a file in a mirrored tree, by its path inside the tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    /// A file's bytes, zstd-compressed, and whether it is executable, the
    /// one mode bit git keeps.
    File {
        path: String,
        data: Blob,
        exec: bool,
    },
    /// A symbolic link, and what it points to.
    Link { path: String, target: String },
    /// A file or link no longer in the tree.
    Removed { path: String },
    /// Bytes added to a file that only grows, zstd-compressed, to go at
    /// `offset`: applied only when the laptop's copy is that long, so it
    /// never lands in the wrong place, and otherwise named in
    /// [`Ack::lengths`] with the length the copy has. Empty, it asks
    /// whether the copy is that long.
    Append {
        path: String,
        offset: u64,
        data: Blob,
    },
}

/// A file the laptop did not append to, as its copy is `len` bytes long, 0
/// when there is none, rather than the offset the bytes were for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Length {
    pub path: String,
    pub len: u64,
}

/// An item copied on one machine, on its way to the others.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Clip {
    /// The name of the machine it was copied on.
    pub origin: String,
    /// When it was copied, on a hybrid logical clock: milliseconds since the
    /// Unix epoch, raised past every stamp the machine has seen, so a copy
    /// made after another arrived beats it even when the clocks disagree.
    pub stamp: u64,
    /// Whether `data` is zstd-compressed.
    pub packed: bool,
    /// UTF-8 text, empty for an image copied without any.
    pub data: Vec<u8>,
    /// An image copied with it, by its header alone: its bytes cross only
    /// to where it is pasted.
    pub image: Option<Image>,
}

/// An image on the clipboard, as the machines that do not hold its bytes
/// know it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Image {
    pub hash: Hash,
    /// The type it was copied as, such as `image/png`.
    pub mime: String,
    pub size: u64,
}

impl std::fmt::Debug for Image {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Image")
            .field("hash", &hex(&self.hash[..8]))
            .field("mime", &self.mime)
            .field("size", &self.size)
            .finish()
    }
}

/// An image's bytes, which `TETHER_DEBUG` shows only the size of.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blob(pub Vec<u8>);

impl std::fmt::Debug for Blob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Blob({} B)", self.0.len())
    }
}

/// Bytes as lowercase hex, as an image's hash names its file.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl Clip {
    /// Which of two clips is newer: the later stamp, then, for two made in
    /// the same millisecond, the origin, so every machine picks the same one.
    pub fn key(&self) -> (u64, &str) {
        (self.stamp, &self.origin)
    }
}

/// Never the text itself, so `TETHER_DEBUG` does not put what was copied,
/// perhaps a password a manager did not mark, in a log.
impl std::fmt::Debug for Clip {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clip")
            .field("origin", &self.origin)
            .field("stamp", &self.stamp)
            .field("packed", &self.packed)
            .field("bytes", &self.data.len())
            .field("image", &self.image)
            .finish()
    }
}

/// The answer to a [`Request`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    /// `None` when it worked, else a one-line reason.
    pub error: Option<String>,
    /// For a status request: the laptop's name and how many seconds it has
    /// been connected.
    pub laptop: Option<String>,
    pub connected_secs: Option<u64>,
    /// For a usage request: the CPU time `tether connect` on the laptop and
    /// tether on the server (the relay and the hub) have each used, in
    /// microseconds, and the bytes the relay has carried each way, leaving
    /// out `bench`'s own.
    pub laptop_cpu_us: Option<u64>,
    pub relay_cpu_us: Option<u64>,
    pub link_bytes: Option<u64>,
    /// For a status request: why the link is off though the laptop is
    /// connected, naming the side whose tether to upgrade.
    pub upgrade: Option<String>,
    /// For a clipboard or screenshot request: the hub holds no bytes for
    /// its image, so the laptop sends them and the request again.
    pub missing: bool,
    /// For a fetch: the image's bytes; for a sample, the sample's.
    pub image: Option<Blob>,
    /// For a mirror hello: what the laptop's copies hold, `None` when the
    /// mirror is off there.
    pub holding: Option<Vec<Have>>,
    /// For a mirror request: each of the repository's trees as the laptop
    /// now has it; for a mirror status, every tree mirrored to the laptop
    /// named in `laptop`, and how far behind it is.
    pub trees: Vec<TreeStatus>,
    /// For a usage request: the CPU time the mirror has used on both
    /// machines, in microseconds, which `laptop_cpu_us` and `relay_cpu_us`
    /// leave out, and the bytes it has carried each way, which `link_bytes`
    /// leaves out.
    pub mirror_cpu_us: Option<u64>,
    pub mirror_bytes: Option<u64>,
    /// For a mirror folder request: each append that did not apply, as the
    /// laptop's copy had another length, so the hub sends from there.
    pub lengths: Vec<Length>,
    /// For a mirror manifest request: what the laptop's copy of the tree
    /// holds; boxed, as every other ack is far smaller.
    pub manifest: Option<Box<Manifest>>,
    /// For a mirror hello: each tree the laptop has taken over, which the
    /// hub then sends nothing of; for a status request, the same of the
    /// laptop named in `laptop`, so the server warns of them.
    pub writing: Vec<Writing>,
    /// For a handback and the requests of it: what the server or the
    /// laptop says of the trees; boxed, as every other ack is far smaller.
    pub handback: Option<Box<Handback>>,
}

/// What an ack says of the trees a laptop hands back.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handback {
    /// For a mirror compare: how the server's branches and trees stand.
    pub compared: Option<Compared>,
    /// For a handback: what became of each tree; for a mirror return,
    /// where the server saved its own state of each tree it gave up.
    pub handed: Vec<Handed>,
}

/// Which side's version of a tree changed on both since a takeover wins
/// when it is handed back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Keep {
    Laptop,
    Server,
}

/// A tree as it stood when a laptop took it over, as handing it back
/// tells the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Since {
    pub tree: String,
    /// The commit HEAD named, and the branch it was on, `None` detached.
    pub head: String,
    pub branch: Option<String>,
    /// The git tree of its working files git does not ignore.
    pub files: String,
    /// Each file of that git tree whose blob is not HEAD's, or that HEAD
    /// has and it has not, so the server can build the same tree from
    /// HEAD without the blobs, and name each file it changed since.
    pub outside: Vec<Entry>,
    /// Each file in its folders outside it, such as its transcripts.
    pub folders: Vec<Holding>,
    /// A time before any change the server made that the laptop may not
    /// have seen, in seconds since the Unix epoch: the server lists these
    /// folders' files written since then and those in `folders`, and
    /// leaves out older ones a laptop's first copy never carried.
    pub since: u64,
}

/// A file of a git tree, by its path in it: its mode, as git writes it in
/// octal, and its blob; `None` for a file the tree does not have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: String,
    pub mode: u32,
    pub oid: Option<String>,
}

/// How the server's branches and trees stand, for a handback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compared {
    pub branches: Vec<Tip>,
    pub trees: Vec<Stood>,
    /// Each path a compare named in `made` that is not a tree the server
    /// has, whoever writes it, so one the laptop made; a path left out is
    /// not made, and the laptop leaves it alone unless it took it over.
    pub made: Vec<Place>,
}

/// A path on the server where a laptop made a tree during a takeover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    pub tree: String,
    /// What holds it on the server, so the tree cannot be made there;
    /// `None` when it is free.
    pub taken: Option<String>,
}

/// A local branch on the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tip {
    /// Its full name, such as `refs/heads/main`.
    pub name: String,
    pub oid: String,
    /// Whether the laptop's branch of the same name is already in its
    /// history, so the server moved it on and the laptop did not.
    pub holds: bool,
    /// Each worktree on the server it is checked out in, mirrored or not.
    pub checked_out: Vec<String>,
}

/// A tree as it stands on the server now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stood {
    pub tree: String,
    /// Why the server has no such tree to take back, `None` when it has.
    pub missing: Option<String>,
    /// Each process on the server whose working folder is in it.
    pub busy: Vec<Busy>,
    pub head: String,
    pub branch: Option<String>,
    /// The git tree of its working files git does not ignore.
    pub files: String,
    /// Each file whose blob differs from the one it had when taken over,
    /// by its path in the tree; empty when `files` is the same.
    pub changed: Vec<String>,
    /// Each file in its folders the laptop named or written since then.
    pub folders: Vec<Holding>,
}

/// A process, by its id and command line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Busy {
    pub pid: u32,
    pub command: String,
}

/// A branch a laptop moved while it was the writer, to move on the
/// server only while it still names `from`; one it made, whose `from` is
/// all zeros, is made only where the server has no branch of its name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Move {
    /// Its full name, such as `refs/heads/main`.
    pub name: String,
    pub from: String,
    pub to: String,
}

/// A tree a laptop hands back: the branch and commit to put it on, and
/// whether its version wins over the server's, changed too, which the
/// server first saves, with each file in `aside`, by its whole path in
/// one of the tree's folders, copied aside. `since` is how it stood at
/// the takeover, and `seen` how the server said it stood when the laptop
/// compared; unless `save` is set, the server takes it back only while it
/// still stands so.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Returning {
    pub tree: String,
    pub head: String,
    pub branch: Option<String>,
    pub save: bool,
    pub aside: Vec<String>,
    pub since: Since,
    pub seen: Stood,
}

/// A tree a laptop made while it was the writer, at a path the server
/// lacks, to make there as a worktree on its branch, or detached at its
/// commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Made {
    pub tree: String,
    pub head: String,
    pub branch: Option<String>,
}

/// What became of a tree handed back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handed {
    pub tree: String,
    /// Why it is still the laptop's, `None` once the server has it back.
    pub left: Option<String>,
    /// Where the side whose version lost was saved, or how a tree made on
    /// the laptop was made on the server, a line each.
    pub saved: Vec<String>,
}

/// A tree a laptop took over while the server was down, so it, not the
/// server, is the one writing it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Writing {
    /// The server's git directory for its repository, as [`Repo::source`].
    pub repo: String,
    pub tree: String,
}

/// What a laptop's copy of a tree holds that git on the server cannot
/// tell. Everything else is read from the laptop's own disk, so nothing of
/// it is kept between joins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// The commit the copy's HEAD names, which the files outside it are
    /// counted against.
    pub head: String,
    /// Each file the copy holds outside HEAD: changed, removed, or
    /// untracked and not ignored.
    pub files: Vec<Outside>,
    /// Each of the tree's folders outside it that is there, by its path.
    pub folders: Vec<Holding>,
}

/// A file of a tree outside its HEAD, by its path in the tree, and what is
/// there, `None` when it is removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outside {
    pub path: String,
    pub held: Option<Held>,
}

/// A file as the laptop holds it: by its hash, so one it holds is not sent
/// again, and its kind, so a mode changed alone is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    /// The BLAKE3 hash of its bytes, or of its target for a link.
    pub hash: Hash,
    pub kind: Kind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    File,
    Exec,
    Link,
}

/// A tree's folder outside it, and each file in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Holding {
    pub folder: String,
    pub files: Vec<Kept>,
}

/// A file in a tree's folder, by its path in the folder: its length, and
/// the BLAKE3 hash of its first [`crate::mirror::PREFIX`] bytes when it
/// only grows, so one rewritten on the server is sent whole rather than
/// added to, and of all of them otherwise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub path: String,
    pub len: u64,
    pub hash: Hash,
}

/// A repository on the server, whole, as the mirror sends it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Repo {
    /// The server's git directory for it, which names it on both machines.
    pub source: String,
    /// Every local branch, so work on one nobody has checked out crosses too.
    pub branches: Vec<Branch>,
    pub remotes: Vec<Remote>,
    /// Its trees under the server's mirror roots.
    pub trees: Vec<Tree>,
    /// The remote-tracking ref of each branch's upstream, such as
    /// `refs/remotes/origin/main`, so how far a branch is ahead of its
    /// upstream reads the same on the laptop.
    pub tracking: Vec<Ref>,
}

/// A ref by its full name, and the commit it names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ref {
    pub name: String,
    pub oid: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Branch {
    /// Without `refs/heads/`.
    pub name: String,
    pub oid: String,
    pub upstream: Option<Upstream>,
}

/// Where a branch pulls from and pushes to, as `branch.<name>.remote` and
/// `branch.<name>.merge` say.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Upstream {
    pub remote: String,
    pub merge: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Remote {
    pub name: String,
    pub url: String,
    /// Its refspecs, as `remote.<name>.fetch` lists them.
    pub fetch: Vec<String>,
}

/// A git worktree: where it is, and what it has checked out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tree {
    pub path: String,
    /// The branch it is on, `None` for a detached HEAD.
    pub branch: Option<String>,
    /// The commit its HEAD names.
    pub oid: String,
}

/// The commits a laptop's copy of a repository has, by its tips, so a
/// bundle leaves out what lies behind them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Have {
    /// The server's git directory for it, as [`Repo::source`].
    pub source: String,
    pub oids: Vec<String>,
}

/// A mirrored tree, and how far the laptop's copy is behind the server's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeStatus {
    pub path: String,
    pub branch: Option<String>,
    pub oid: String,
    pub state: TreeState,
    /// Whether files saved on the server may be missing from the laptop's
    /// copy, as after inotify dropped events or a `.gitignore` changed, until
    /// the next catch-up.
    pub stale: bool,
    /// Files left on the server as too large to send, by their paths in
    /// the tree.
    pub skipped: Vec<String>,
    /// When the laptop's copy last caught up with the server's, in seconds
    /// since the Unix epoch, as the laptop recorded it; filled in there.
    pub caught_up: Option<u64>,
}

impl TreeStatus {
    pub fn of(tree: &Tree, state: TreeState) -> TreeStatus {
        TreeStatus {
            path: tree.path.clone(),
            branch: tree.branch.clone(),
            oid: tree.oid.clone(),
            state,
            stale: false,
            skipped: Vec::new(),
            caught_up: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TreeState {
    /// On the same branch, at the same commit.
    InStep,
    /// This many commits behind, or on another branch at none.
    Behind(u64),
    /// On its way to the laptop now.
    Copying,
    /// Not sent yet.
    Waiting,
    /// Left alone on the laptop, and why, such as a folder tether did not
    /// make at its path.
    Refused(String),
    /// Why the last copy did not apply.
    Failed(String),
    /// Taken over by the laptop, which the server sends nothing of.
    TakenOver,
}

impl std::fmt::Display for TreeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TreeState::InStep => write!(f, "in step"),
            TreeState::Behind(0) => write!(f, "behind, on its way"),
            TreeState::Behind(1) => write!(f, "1 commit behind"),
            TreeState::Behind(n) => write!(f, "{n} commits behind"),
            TreeState::Copying => write!(f, "copying"),
            TreeState::Waiting => write!(f, "waiting to be sent"),
            TreeState::Refused(reason) => write!(f, "left alone: {reason}"),
            TreeState::Failed(reason) => write!(f, "failed: {reason}"),
            TreeState::TakenOver => write!(f, "taken over by the laptop"),
        }
    }
}

impl Ack {
    pub fn ok() -> Ack {
        Ack::default()
    }

    pub fn error(reason: impl Into<String>) -> Ack {
        Ack {
            error: Some(reason.into()),
            ..Ack::ok()
        }
    }
}

/// Only web pages may be opened: a request cannot reach a file, a custom URL
/// scheme or a browser flag on the laptop.
pub fn check_url(url: &str) -> Result<(), String> {
    let lower = url.to_ascii_lowercase();
    let web = lower.starts_with("http://") || lower.starts_with("https://");
    if !web || url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!(
            "only http and https URLs can be opened, not {url:?}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_web_urls_pass() {
        for ok in ["http://localhost:5173/", "HTTPS://example.com/a?b=c"] {
            assert!(check_url(ok).is_ok(), "{ok}");
        }
        for bad in [
            "file:///etc/passwd",
            "javascript:alert(1)",
            "--disable-web-security",
            "localhost:5173",
            "http://a b",
            "http://a\nb",
        ] {
            assert!(check_url(bad).is_err(), "{bad}");
        }
    }
}
