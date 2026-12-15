//! The link: what `tether connect` on the laptop and `tether relay` on the
//! server say to each other over ssh's stdin and stdout, in both directions.
//!
//! Each side opens with one JSON hello line naming its [`VERSION`]. A tether
//! from before the hello skips that line as it skips any it cannot read, so
//! it never sees a byte of what follows: each side switches to frames only
//! once it has read a hello with its own version.
//!
//! After the hello, everything is frames:
//!
//! ```text
//! stream: u8 | length: u32, big-endian | payload: length bytes
//! ```
//!
//! A message is a [`Message`] encoded with postcard, so raw bytes cross as
//! they are, never base64. A message longer than [`CHUNK`] goes in several
//! frames, each but the last with [`MORE`] set in its stream byte, so a
//! control frame can go out between two chunks of a large transfer. Each side
//! writes the control stream first, then clipboard, then bulk. An ack goes
//! on its request's stream, so an image coming back to a fetch waits behind
//! a text as the fetch did.
//!
//! Either side can start a request; each keeps the ids it started waiting
//! for their acks. `TETHER_DEBUG=1` prints every frame to stderr.

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufRead, BufWriter, Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::protocol::{Ack, Request};

/// The link's version, raised whenever a frame or a message changes shape.
/// The JSON lines before the hello were version 1.
pub const VERSION: u32 = 6;

/// How long a side waits for the other's hello once the connection is up.
/// Both send theirs at once, so only a tether from before the hello takes
/// this long.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(3);

/// The most payload a frame carries: small enough that a control frame waits
/// for at most one chunk of a large transfer, large enough that a 20 MB one
/// costs a few hundred frame headers.
const CHUNK: usize = 64 * 1024;
/// The most a whole message may be once its chunks are joined. A peer past
/// it is broken, and buffering its frames would grow without end.
pub const MAX_MESSAGE: usize = 64 * 1024 * 1024;
/// A stream byte and a 4-byte length.
const HEADER: usize = 5;
/// Set in the stream byte of every frame of a message but its last.
const MORE: u8 = 0x80;

/// The streams a frame can travel on, in the order each side writes them.
#[derive(Debug, Clone, Copy)]
pub enum Stream {
    Control,
    Clipboard,
    Bulk,
}

impl Stream {
    const BY_PRIORITY: [Stream; 3] = [Stream::Control, Stream::Clipboard, Stream::Bulk];

    fn from_byte(byte: u8) -> Option<Stream> {
        Stream::BY_PRIORITY.get(usize::from(byte)).copied()
    }
}

/// What a frame, or a run of frames, carries.
#[derive(Debug, Serialize, Deserialize)]
enum Message {
    Request { id: u64, request: Request },
    Ack { id: u64, ack: Ack },
}

/// The line each side opens with, `{"type":"hello","version":6}`. An enum,
/// since serde checks the tag only of an enum.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Hello {
    Hello { version: u32 },
}

/// The line a side opens with.
pub fn hello() -> String {
    serde_json::to_string(&Hello::Hello { version: VERSION }).unwrap()
}

/// Reads lines until the other side's hello and returns its version, or
/// `None` when the stream ends first. Anything before the hello, such as a
/// shell profile's greeting, is not for tether.
pub fn read_hello(reader: &mut impl BufRead) -> io::Result<Option<u32>> {
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        if let Ok(Hello::Hello { version }) = serde_json::from_slice(line.trim_ascii()) {
            return Ok(Some(version));
        }
    }
}

/// What `status` says when the two sides' tethers cannot talk, naming the
/// one to upgrade. `peer` and `here` name the machines, such as "devbox" and
/// "this laptop"; `theirs` is the other side's version, `None` when it sent
/// no hello, as a tether from before the hello does not.
pub fn mismatch(peer: &str, here: &str, theirs: Option<u32>) -> String {
    let (older, newer) = if theirs.is_some_and(|version| version > VERSION) {
        (here, peer)
    } else {
        (peer, here)
    };
    format!(
        "tether on {older} is older than on {newer}, so tabs, notifications, the clipboard and the mirror are off; upgrade tether on {older}"
    )
}

/// Why a request got no ack.
#[derive(Debug, PartialEq, Eq)]
pub enum Failed {
    /// The other side has gone.
    Closed,
    /// The other side did not answer within the request's timeout.
    NoAnswer,
    /// The message is over [`MAX_MESSAGE`], which the other side would refuse.
    TooLarge,
}

/// One side of the link, once both hellos have been read.
pub struct Link {
    /// "laptop" or "relay", for `TETHER_DEBUG`.
    side: &'static str,
    outbox: Mutex<Outbox>,
    /// Signalled when a frame is queued or the link closes.
    ready: Condvar,
    waiting: Mutex<HashMap<u64, Waiter>>,
    next_id: AtomicU64,
    /// Frame bytes carried each way, leaving out `bench`'s own and the
    /// mirror's.
    bytes: AtomicU64,
    /// The mirror's frame bytes carried each way.
    mirror_bytes: AtomicU64,
    /// When the last frame arrived from the other side, in seconds since
    /// the Unix epoch, 0 before the first.
    received: AtomicU64,
}

/// Which count a message's bytes go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Count {
    /// `bench`'s own, which go to none, so they do not count as the
    /// traffic they measure.
    Bench,
    Mirror,
    Idle,
}

impl Count {
    fn of(request: &Request) -> Count {
        if request.is_bench() {
            Count::Bench
        } else if request.is_mirror() {
            Count::Mirror
        } else {
            Count::Idle
        }
    }
}

/// A request this side started, waiting for its ack.
struct Waiter {
    ack: Sender<Ack>,
    count: Count,
}

/// Frames waiting to be written, one queue per stream in priority order.
struct Outbox {
    queues: [VecDeque<Frame>; 3],
    open: bool,
}

struct Frame {
    stream: Stream,
    more: bool,
    payload: Vec<u8>,
    /// On a message's last frame with `TETHER_DEBUG` set, the message.
    shown: Option<String>,
}

static DEBUG: LazyLock<bool> =
    LazyLock::new(|| std::env::var_os("TETHER_DEBUG").is_some_and(|value| value == "1"));

impl Link {
    /// Starts writing frames to `writer` on a thread of their own.
    pub fn start(side: &'static str, writer: impl Write + Send + 'static) -> Arc<Link> {
        let link = Arc::new(Link {
            side,
            outbox: Mutex::new(Outbox {
                queues: Default::default(),
                open: true,
            }),
            ready: Condvar::new(),
            waiting: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            mirror_bytes: AtomicU64::new(0),
            received: AtomicU64::new(0),
        });
        let writing = Arc::clone(&link);
        thread::spawn(move || writing.write_frames(BufWriter::new(writer)));
        link
    }

    /// Sends a request to the other side and waits for its ack.
    pub fn request(&self, request: Request) -> Result<Ack, Failed> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        let count = Count::of(&request);
        let timeout = request.timeout();
        let stream = request.stream();
        let (tx, rx) = mpsc::channel();
        self.waiting
            .lock()
            .unwrap()
            .insert(id, Waiter { ack: tx, count });
        let ack = self
            .send(stream, &Message::Request { id, request }, count)
            .and_then(|()| {
                rx.recv_timeout(timeout).map_err(|err| match err {
                    RecvTimeoutError::Timeout => Failed::NoAnswer,
                    RecvTimeoutError::Disconnected => Failed::Closed,
                })
            });
        self.waiting.lock().unwrap().remove(&id);
        ack
    }

    /// Frame bytes carried each way so far, leaving out `bench`'s own and
    /// the mirror's.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::SeqCst)
    }

    /// The mirror's frame bytes carried each way so far.
    pub fn mirror_bytes(&self) -> u64 {
        self.mirror_bytes.load(Ordering::SeqCst)
    }

    /// When the last frame arrived from the other side, in seconds since
    /// the Unix epoch, 0 before the first.
    pub fn received(&self) -> u64 {
        self.received.load(Ordering::SeqCst)
    }

    /// Reads frames until the other side goes away, passing acks to the
    /// requests waiting for them and each request to `handle` on a thread of
    /// its own, so a slow one holds up nothing else. Then closes the link.
    pub fn serve(
        self: &Arc<Self>,
        mut reader: impl Read,
        handle: impl Fn(Request) -> Ack + Send + Sync + 'static,
    ) {
        let handle = Arc::new(handle);
        // A message split into chunks, per stream, and how many frames so far.
        let mut partial: [(Vec<u8>, usize); 3] = Default::default();
        loop {
            let mut head = [0u8; HEADER];
            if reader.read_exact(&mut head).is_err() {
                break;
            }
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            // Past a frame it cannot read, nothing on the link can be trusted.
            let Some(stream) = Stream::from_byte(head[0] & !MORE) else {
                break;
            };
            let (message, frames) = &mut partial[stream as usize];
            let start = message.len();
            if len > CHUNK || start + len > MAX_MESSAGE {
                break;
            }
            message.resize(start + len, 0);
            if reader.read_exact(&mut message[start..]).is_err() {
                break;
            }
            *frames += 1;
            self.received.store(crate::state::now(), Ordering::SeqCst);
            if head[0] & MORE != 0 {
                self.show("received", stream, len, true, None);
                continue;
            }
            let (message, frames) = std::mem::take(&mut partial[stream as usize]);
            let bytes = (message.len() + HEADER * frames) as u64;
            // A message this version does not know is skipped, not fatal.
            let decoded = postcard::from_bytes::<Message>(&message);
            if *DEBUG {
                let shown = match &decoded {
                    Ok(message) => format!("{message:?}"),
                    Err(err) => format!("not understood ({err})"),
                };
                self.show("received", stream, len, false, Some(&shown));
            }
            match decoded {
                Ok(message) => self.receive(message, bytes, &handle),
                Err(_) => self.count(Count::Idle, bytes),
            }
        }
        self.close();
    }

    fn receive(
        self: &Arc<Self>,
        message: Message,
        bytes: u64,
        handle: &Arc<impl Fn(Request) -> Ack + Send + Sync + 'static>,
    ) {
        match message {
            Message::Ack { id, ack } => {
                let waiter = self.waiting.lock().unwrap().remove(&id);
                self.count(
                    waiter.as_ref().map_or(Count::Idle, |waiter| waiter.count),
                    bytes,
                );
                if let Some(waiter) = waiter {
                    let _ = waiter.ack.send(ack);
                }
            }
            Message::Request { id, request } => {
                let count = Count::of(&request);
                let stream = request.stream();
                self.count(count, bytes);
                let link = Arc::clone(self);
                let handle = Arc::clone(handle);
                thread::spawn(move || {
                    let ack = handle(request);
                    let _ = link.send(stream, &Message::Ack { id, ack }, count);
                });
            }
        }
    }

    /// Queues a message on `stream`, split into chunks when it is long.
    fn send(&self, stream: Stream, message: &Message, count: Count) -> Result<(), Failed> {
        // Encoding into memory fails only on types postcard cannot encode,
        // which Message is not.
        let payload = postcard::to_allocvec(message).expect("a message always encodes");
        if payload.len() > MAX_MESSAGE {
            return Err(Failed::TooLarge);
        }
        let chunks: Vec<&[u8]> = payload.chunks(CHUNK).collect();
        let mut shown = DEBUG.then(|| format!("{message:?}"));
        let mut outbox = self.outbox.lock().unwrap();
        if !outbox.open {
            return Err(Failed::Closed);
        }
        self.count(count, (payload.len() + HEADER * chunks.len()) as u64);
        let last = chunks.len() - 1;
        for (i, chunk) in chunks.into_iter().enumerate() {
            outbox.queues[stream as usize].push_back(Frame {
                stream,
                more: i < last,
                payload: chunk.to_vec(),
                shown: if i == last { shown.take() } else { None },
            });
        }
        self.ready.notify_one();
        Ok(())
    }

    /// Writes queued frames, always from the highest stream that has one,
    /// until the link closes or the other side stops reading.
    fn write_frames(&self, mut out: impl Write) {
        loop {
            let frame = {
                let mut outbox = self.outbox.lock().unwrap();
                loop {
                    if !outbox.open {
                        return;
                    }
                    if let Some(frame) = outbox.queues.iter_mut().find_map(VecDeque::pop_front) {
                        break frame;
                    }
                    outbox = self.ready.wait(outbox).unwrap();
                }
            };
            self.show(
                "sent",
                frame.stream,
                frame.payload.len(),
                frame.more,
                frame.shown.as_deref(),
            );
            let mut head = [0u8; HEADER];
            head[0] = frame.stream as u8 | if frame.more { MORE } else { 0 };
            head[1..].copy_from_slice(&(frame.payload.len() as u32).to_be_bytes());
            let written = out
                .write_all(&head)
                .and_then(|()| out.write_all(&frame.payload))
                .and_then(|()| out.flush());
            if written.is_err() {
                self.close();
                return;
            }
        }
    }

    /// Stops writing and fails every request still waiting for an ack.
    fn close(&self) {
        let mut outbox = self.outbox.lock().unwrap();
        outbox.open = false;
        outbox.queues = Default::default();
        drop(outbox);
        self.ready.notify_all();
        self.waiting.lock().unwrap().clear();
    }

    fn count(&self, count: Count, bytes: u64) {
        match count {
            Count::Bench => {}
            Count::Mirror => {
                self.mirror_bytes.fetch_add(bytes, Ordering::SeqCst);
            }
            Count::Idle => {
                self.bytes.fetch_add(bytes, Ordering::SeqCst);
            }
        }
    }

    /// With `TETHER_DEBUG=1`, one line on stderr per frame.
    fn show(&self, way: &str, stream: Stream, len: usize, more: bool, message: Option<&str>) {
        if !*DEBUG {
            return;
        }
        let what = if more {
            "a chunk, more to come"
        } else {
            message.unwrap_or("")
        };
        eprintln!(
            "tether {}: {way} {stream:?} frame, {len} B: {what}",
            self.side
        );
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;
    use std::time::Instant;

    use super::*;

    #[test]
    fn a_request_the_laptop_starts_reaches_the_server_and_its_ack_comes_back() {
        let (on_laptop, on_server) = UnixStream::pair().unwrap();
        let laptop = Link::start("laptop", on_laptop.try_clone().unwrap());
        let server = Link::start("relay", on_server.try_clone().unwrap());
        let (seen, server_saw) = mpsc::channel();
        let serving = Arc::clone(&server);
        thread::spawn(move || {
            serving.serve(on_server, move |request| {
                seen.send(request).unwrap();
                Ack::error("answered by the server")
            })
        });
        let serving = Arc::clone(&laptop);
        thread::spawn(move || serving.serve(on_laptop, |_| Ack::ok()));

        let ack = laptop.request(Request::Notify { text: "hi".into() });
        assert_eq!(ack, Ok(Ack::error("answered by the server")));
        assert_eq!(
            server_saw.try_recv(),
            Ok(Request::Notify { text: "hi".into() })
        );
        // And the other way, on the same link.
        assert_eq!(server.request(Request::Ping), Ok(Ack::ok()));
    }

    #[test]
    fn a_peer_that_never_ends_its_message_is_cut_off() {
        let (mut peer, on_server) = UnixStream::pair().unwrap();
        let server = Link::start("relay", on_server.try_clone().unwrap());
        let (done, served) = mpsc::channel();
        thread::spawn(move || {
            server.serve(on_server, |_| Ack::ok());
            done.send(()).unwrap();
        });
        // Chunk after chunk of one message, each marked with more to come,
        // until the link stops reading.
        thread::spawn(move || {
            let mut frame = vec![Stream::Bulk as u8 | MORE];
            frame.extend_from_slice(&(CHUNK as u32).to_be_bytes());
            frame.resize(HEADER + CHUNK, 0);
            while peer.write_all(&frame).is_ok() {}
        });
        assert_eq!(served.recv_timeout(Duration::from_secs(10)), Ok(()));
    }

    /// Reads at most 16 KB a millisecond, so 20 MB takes over a second, as
    /// on a slow network.
    struct Slow(UnixStream);

    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            thread::sleep(Duration::from_millis(1));
            let n = buf.len().min(16 * 1024);
            self.0.read(&mut buf[..n])
        }
    }

    #[test]
    fn a_control_message_overtakes_a_large_transfer() {
        let (on_laptop, on_server) = UnixStream::pair().unwrap();
        let (got, laptop_got) = mpsc::channel();
        let laptop = Link::start("laptop", on_laptop.try_clone().unwrap());
        let server = Link::start("relay", on_server.try_clone().unwrap());
        let serving = Arc::clone(&laptop);
        thread::spawn(move || {
            serving.serve(Slow(on_laptop), move |request| {
                got.send(request).unwrap();
                Ack::ok()
            })
        });
        let serving = Arc::clone(&server);
        thread::spawn(move || serving.serve(on_server, |_| Ack::ok()));

        // Large enough to still be crossing when the small message is sent, small
        // enough to finish through the slow reader on a slow macOS runner.
        let text = "x".repeat(4 << 20);
        let large = Message::Request {
            id: 1_000,
            request: Request::Notify { text: text.clone() },
        };
        server.send(Stream::Bulk, &large, Count::Idle).unwrap();
        // Well under way, and far from done.
        thread::sleep(Duration::from_millis(100));

        let sent = Instant::now();
        let url = "http://localhost:5173/".to_string();
        let ack = server.request(Request::Open { url: url.clone() });
        let took = sent.elapsed();
        assert_eq!(ack, Ok(Ack::ok()));
        assert!(took < Duration::from_millis(100), "took {took:?}");

        assert_eq!(laptop_got.recv().unwrap(), Request::Open { url });
        let after = laptop_got.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            after,
            Request::Notify { text },
            "the transfer arrived whole"
        );
    }

    #[test]
    fn noise_before_the_hello_is_skipped() {
        let lines = format!(
            "welcome from a noisy .bashrc\n{{\"type\":\"open\",\"version\":9}}\n{}\n\x00\x01binary",
            hello()
        );
        let mut reader = lines.as_bytes();
        assert_eq!(read_hello(&mut reader).unwrap(), Some(VERSION));
        assert_eq!(reader, b"\x00\x01binary");
        assert_eq!(read_hello(&mut "no hello\n".as_bytes()).unwrap(), None);
    }
}
