//! The shared clipboard end to end on a desktop whose Wayland clipboard
//! cannot be watched, as GNOME's cannot, through its X11 clipboard instead.
//!
//! Most tests run a laptop that is a stand-in GNOME, offering no
//! data-control, beside a headless X server (Xvfb) of its own, its
//! `tether connect` joined through stand-in ssh to the hub, as a laptop and
//! a server are. Copies there are made and pasted with xclip, as an X11
//! application does, and on the server with tether's stand-ins, as Claude
//! Code there does.
//!
//! The last runs a real headless GNOME compositor, mutter, which keeps the
//! X11 clipboard of its XWayland in step with its Wayland one, and copies
//! and pastes on the Wayland side with wl-copy and wl-paste.
//!
//! Needs Xvfb and xclip, and for the last mutter, Xwayland, dbus-daemon,
//! python3 with GObject, and wl-clipboard, as the Linux CI job installs
//! them; without them each test says so and passes.

#![cfg(target_os = "linux")]

mod common;

use std::ffi::OsStr;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::{
    Connect, Gnome, Sandbox, clipboard_status, copy_on_server, paste_on_server, png, runtime,
    server, servers_laptops, start_connect_with, stdout, wait_for_status,
};

/// What a laptop's clipboard status says once it shares the clipboard
/// through X11.
const SHARED: &str = "shared through the X11 clipboard (XWayland)";

/// How long a paste or a crossing may take before the test calls it hung.
/// Not a budget: an image of a few MiB takes 2 s in a debug build here, and
/// over 10 s with four times as much to run as there are CPUs.
const HANG: Duration = Duration::from_secs(30);

/// Why a test cannot run here, if it cannot: which of `programs` are not on
/// PATH.
fn missing(programs: &[&str]) -> Option<String> {
    let missing: Vec<&str> = programs
        .iter()
        .copied()
        .filter(|program| {
            Command::new("sh")
                .args(["-c", &format!("command -v {program}")])
                .stdout(Stdio::null())
                .status()
                .is_ok_and(|status| !status.success())
        })
        .collect();
    (!missing.is_empty()).then(|| format!("{} not on PATH", missing.join(", ")))
}

/// An X11 display number no server here uses, far from the low ones a
/// desktop or mutter takes, and apart for each test in this process.
fn free_display() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    loop {
        let number =
            300 + (std::process::id() % 200) as u16 * 8 + NEXT.fetch_add(1, Ordering::SeqCst);
        let taken = Path::new(&format!("/tmp/.X11-unix/X{number}")).exists()
            || Path::new(&format!("/tmp/.X{number}-lock")).exists();
        if !taken {
            return number;
        }
    }
}

/// A process started in a process group of its own, killed with all it
/// started when dropped, so a test that fails, even while still starting
/// it, leaves none running.
struct Group(Child);

impl Drop for Group {
    fn drop(&mut self) {
        // SAFETY: killpg only sends a signal.
        unsafe { libc::killpg(self.0.id() as i32, libc::SIGKILL) };
        let _ = self.0.wait();
    }
}

/// Starts a headless X server at `number`, killed when dropped, and
/// returns once it answers them. Its socket takes connections before that,
/// while it is still starting, for over a second the first time a machine runs
/// it. It is told not to reset once the last client leaves, as the one asking
/// here may be.
fn xvfb(number: u16, log: &Path) -> Group {
    let log = fs::File::create(log).unwrap();
    let child = Command::new("Xvfb")
        .args([
            &format!(":{number}"),
            "-nolisten",
            "tcp",
            "-screen",
            "0",
            "64x64x24",
            "-noreset",
        ])
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .process_group(0)
        .spawn()
        .unwrap();
    let xvfb = Group(child);
    let socket = format!("/tmp/.X11-unix/X{number}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !answers(&socket) {
        assert!(Instant::now() < deadline, "Xvfb did not start");
        thread::sleep(Duration::from_millis(20));
    }
    xvfb
}

/// Whether the X server at `socket` lets a client in: X11's opening request,
/// little-endian, for version 11.0 with no authorization, to which a yes
/// starts with a 1.
fn answers(socket: &str) -> bool {
    let Ok(mut server) = UnixStream::connect(socket) else {
        return false;
    };
    let _ = server.set_read_timeout(Some(Duration::from_secs(10)));
    let mut reply = [0; 1];
    server
        .write_all(&[b'l', 0, 11, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .and_then(|()| server.read_exact(&mut reply))
        .is_ok()
        && reply == [1]
}

/// A laptop whose desktop is like GNOME's: a Wayland desktop offering no
/// data-control, and an X server beside it.
struct Laptop {
    runtime: PathBuf,
    number: u16,
    _gnome: Gnome,
    x: Option<Group>,
}

impl Laptop {
    fn new(sandbox: &Sandbox, name: &str) -> Laptop {
        let mut laptop = Laptop::without_x(sandbox, name);
        laptop.start_x();
        laptop
    }

    /// One whose X server is not up yet, as at login.
    fn without_x(sandbox: &Sandbox, name: &str) -> Laptop {
        let runtime = runtime(sandbox, name);
        let gnome = Gnome::listen(&runtime.join("wayland-0"));
        Laptop {
            runtime,
            number: free_display(),
            _gnome: gnome,
            x: None,
        }
    }

    fn start_x(&mut self) {
        self.x = Some(xvfb(self.number, &self.runtime.join("xvfb.log")));
    }

    /// Ends the X server, as a desktop's XWayland ending does.
    fn stop_x(&mut self) {
        self.x = None;
    }

    fn display(&self) -> String {
        format!(":{}", self.number)
    }

    /// Starts `tether connect` here, not waiting for anything.
    fn start_connect(&self, sandbox: &Sandbox) -> Connect {
        let display = self.display();
        start_connect_with(
            sandbox,
            &self.runtime,
            Some(Path::new("wayland-0")),
            &[("DISPLAY", OsStr::new(&display))],
        )
    }

    /// Starts `tether connect` here, and waits until it is linked to the
    /// server and sharing the clipboard.
    fn connect(&self, sandbox: &Sandbox) -> Connect {
        let connect = self.start_connect(sandbox);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = clipboard_status(&self.runtime);
            if status == SHARED && servers_laptops(sandbox) == 1 {
                return connect;
            }
            assert!(
                Instant::now() < deadline,
                "not linked and sharing: {status:?}\n{}",
                connect.log()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn xclip(&self) -> Command {
        let mut cmd = Command::new("xclip");
        cmd.args(["-selection", "clipboard"])
            .env("DISPLAY", self.display())
            .env_remove("XAUTHORITY");
        cmd
    }

    /// Copies `bytes` as an X11 application does, as `target` or as text
    /// with none, holding the clipboard until something else is copied.
    fn copy_as(&self, target: Option<&str>, bytes: &[u8]) -> Holder {
        let mut cmd = self.xclip();
        if let Some(target) = target {
            cmd.args(["-t", target]);
        }
        let mut child = cmd
            // In the foreground, ending once something else is copied.
            .args(["-quiet", "-i"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(bytes).unwrap();
        drop(child.stdin.take());
        Holder(child)
    }

    /// What pastes here as `target`, `None` when nothing does.
    /// xclip waits for ever for an answer, so one that never comes, as
    /// from a tether no longer serving pastes, fails the test here rather
    /// than hang it.
    fn paste_as(&self, target: &str) -> Option<Vec<u8>> {
        let mut child = self
            .xclip()
            .args(["-o", "-t", target])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // Read meanwhile, as a large paste fills the pipe before xclip ends.
        let mut stdout = child.stdout.take().unwrap();
        let read = thread::spawn(move || {
            let mut bytes = Vec::new();
            stdout.read_to_end(&mut bytes).map(|_| bytes)
        });
        let deadline = Instant::now() + HANG;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("nothing answered the paste as {target}");
            }
            thread::sleep(Duration::from_millis(10));
        };
        let bytes = read.join().unwrap().unwrap();
        status.success().then_some(bytes)
    }

    /// Waits for the clipboard here to offer `target`.
    fn wait_to_offer(&self, target: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let targets = self.paste_as("TARGETS").unwrap_or_default();
            let targets = String::from_utf8_lossy(&targets);
            if targets.lines().any(|offered| offered == target) {
                return;
            }
            assert!(Instant::now() < deadline, "never offered: {targets}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits for `text` to paste here.
    fn wait_to_paste(&self, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.paste_as("UTF8_STRING").as_deref() != Some(text.as_bytes()) {
            assert!(Instant::now() < deadline, "{text:?} never pasted here");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// An application holding the clipboard, killed when dropped.
struct Holder(Child);

impl Holder {
    fn holds_the_clipboard(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Waits for the server to paste `bytes` as `mime`, and returns how long
/// that took from `since`.
fn wait_on_server(sandbox: &Sandbox, mime: &str, bytes: &[u8], since: Instant) -> Duration {
    let deadline = Instant::now() + HANG;
    while paste_on_server(sandbox, mime).as_deref() != Some(bytes) {
        assert!(
            Instant::now() < deadline,
            "the {} bytes copied never reached the server",
            bytes.len()
        );
        thread::sleep(Duration::from_millis(10));
    }
    since.elapsed()
}

#[test]
fn text_copied_in_an_x11_application_reaches_the_server_and_back_crossing_once() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-text");
    let laptop = Laptop::new(&sandbox, "laptop");
    let on_laptop = laptop.connect(&sandbox);

    let copied = Instant::now();
    let mut holder = laptop.copy_as(None, "cargo test --locked".as_bytes());
    let took = wait_on_server(&sandbox, "text/plain", b"cargo test --locked", copied);
    eprintln!("laptop to server: {took:?}");
    // Had it come back, tether would have taken the clipboard from xclip,
    // which would have ended.
    thread::sleep(Duration::from_millis(500));
    assert!(holder.holds_the_clipboard(), "the copy came back");

    // As `echo hi | wl-copy` on the server.
    copy_on_server(&sandbox, None, "hï\n".as_bytes());
    laptop.wait_to_paste("hï\n");
    for text in ["text/plain;charset=utf-8", "STRING", "TEXT"] {
        assert_eq!(laptop.paste_as(text).as_deref(), Some("hï\n".as_bytes()));
    }
    assert!(
        on_laptop.sends_no_more("Clipboard", 1),
        "it went back to the server: {}",
        on_laptop.log()
    );
}

#[test]
fn an_image_too_large_for_one_piece_crosses_whole_both_ways() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-image");
    let laptop = Laptop::new(&sandbox, "laptop");
    let on_laptop = laptop.connect(&sandbox);

    // Over the 4 MiB xclip hands over at once, so it comes by INCR.
    let shot = png(5 << 20);
    let _holder = laptop.copy_as(Some("image/png"), &shot);
    wait_on_server(&sandbox, "image/png", &shot, Instant::now());

    // Over what tether hands over at once, so it goes by INCR; fetched
    // only once pasted.
    let other = png(3 << 20);
    copy_on_server(&sandbox, Some("image/png"), &other);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let targets = laptop.paste_as("TARGETS").unwrap_or_default();
        let targets = String::from_utf8_lossy(&targets);
        if targets.lines().any(|target| target == "image/png") {
            assert!(
                targets
                    .lines()
                    .any(|target| target == "application/x-tether-item"),
                "{targets}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "never offered: {targets}");
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(on_laptop.sent("Fetch"), 0, "{}", on_laptop.log());
    assert!(laptop.paste_as("image/png") == Some(other.clone()));
    assert!(laptop.paste_as("image/png") == Some(other));
    assert_eq!(on_laptop.sent("Fetch"), 1, "{}", on_laptop.log());
}

/// A stand-in password manager on X11: it offers text and
/// `x-kde-passwordManagerHint`, as KeePassXC does, and answers until
/// something else is copied.
mod password_manager {
    use std::thread;

    use x11rb::connection::Connection;
    use x11rb::protocol::Event;
    use x11rb::protocol::xproto::{
        AtomEnum, ConnectionExt, CreateWindowAux, EventMask, PropMode, SELECTION_NOTIFY_EVENT,
        SelectionNotifyEvent, WindowClass,
    };
    use x11rb::rust_connection::RustConnection;
    use x11rb::wrapper::ConnectionExt as _;
    use x11rb::{COPY_DEPTH_FROM_PARENT, COPY_FROM_PARENT, CURRENT_TIME, NONE};

    /// Copies `password` on the X server at `display`, and returns once it
    /// holds the clipboard.
    pub fn copy(display: &str, password: &'static str) {
        let (conn, screen) = RustConnection::connect(Some(display)).unwrap();
        let atom = |name: &str| {
            conn.intern_atom(false, name.as_bytes())
                .unwrap()
                .reply()
                .unwrap()
                .atom
        };
        let (clipboard, targets, utf8, hint) = (
            atom("CLIPBOARD"),
            atom("TARGETS"),
            atom("UTF8_STRING"),
            atom("x-kde-passwordManagerHint"),
        );
        let window = conn.generate_id().unwrap();
        conn.create_window(
            COPY_DEPTH_FROM_PARENT,
            window,
            conn.setup().roots[screen].root,
            0,
            0,
            1,
            1,
            0,
            WindowClass::INPUT_ONLY,
            COPY_FROM_PARENT,
            &CreateWindowAux::new(),
        )
        .unwrap();
        conn.set_selection_owner(window, clipboard, CURRENT_TIME)
            .unwrap();
        conn.get_selection_owner(clipboard)
            .unwrap()
            .reply()
            .unwrap();
        thread::spawn(move || {
            while let Ok(event) = conn.wait_for_event() {
                let request = match event {
                    Event::SelectionRequest(request) => request,
                    Event::SelectionClear(_) => return,
                    _ => continue,
                };
                let property = if request.target == targets {
                    conn.change_property32(
                        PropMode::REPLACE,
                        request.requestor,
                        request.property,
                        AtomEnum::ATOM,
                        &[targets, utf8, hint],
                    )
                    .unwrap();
                    request.property
                } else if request.target == utf8 || request.target == hint {
                    let value = if request.target == utf8 {
                        password
                    } else {
                        "secret"
                    };
                    conn.change_property8(
                        PropMode::REPLACE,
                        request.requestor,
                        request.property,
                        request.target,
                        value.as_bytes(),
                    )
                    .unwrap();
                    request.property
                } else {
                    NONE
                };
                let notify = SelectionNotifyEvent {
                    response_type: SELECTION_NOTIFY_EVENT,
                    sequence: 0,
                    time: request.time,
                    requestor: request.requestor,
                    selection: request.selection,
                    target: request.target,
                    property,
                };
                conn.send_event(false, request.requestor, EventMask::NO_EVENT, notify)
                    .unwrap();
                conn.flush().unwrap();
            }
        });
    }
}

#[test]
fn a_password_copied_from_a_password_manager_stays_on_the_laptop() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-secret");
    let laptop = Laptop::new(&sandbox, "laptop");
    let on_laptop = laptop.connect(&sandbox);

    password_manager::copy(&laptop.display(), "hunter2");
    assert_eq!(
        laptop.paste_as("UTF8_STRING").as_deref(),
        Some(&b"hunter2"[..])
    );
    thread::sleep(Duration::from_millis(1000));
    assert_eq!(on_laptop.sent("Clipboard"), 0, "{}", on_laptop.log());
    assert_ne!(
        paste_on_server(&sandbox, "text/plain").as_deref(),
        Some(&b"hunter2"[..]),
        "the password crossed"
    );

    let _holder = laptop.copy_as(None, b"not a secret");
    wait_on_server(&sandbox, "text/plain", b"not a secret", Instant::now());
}

#[test]
fn a_connect_started_before_xwayland_shares_the_clipboard_as_soon_as_it_is_up() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-later");
    let mut laptop = Laptop::without_x(&sandbox, "laptop");
    let _connect = laptop.start_connect(&sandbox);
    wait_for_status(
        &laptop.runtime,
        "off: waiting for XWayland at /tmp/.X11-unix/X",
    );
    // Long enough that a watcher retrying on a timer, after 1, 2 and then 4
    // seconds, is in a long wait.
    thread::sleep(Duration::from_millis(3500));

    laptop.start_x();
    let up = Instant::now();
    while clipboard_status(&laptop.runtime) != SHARED {
        assert!(
            up.elapsed() < Duration::from_millis(1000),
            "tether did not notice XWayland come up: {}",
            clipboard_status(&laptop.runtime)
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_connect_started_before_any_x_server_waits_for_the_socket_directory_too() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    // As before the first X server since boot. Only a machine without the
    // directory can run this: once there, it is root's, and only root could
    // take it away, so CI runs this alone before making it for mutter.
    if Path::new("/tmp/.X11-unix").exists() {
        eprintln!("skipped: /tmp/.X11-unix is there already");
        return;
    }
    let sandbox = server("x11-no-dir");
    let mut laptop = Laptop::without_x(&sandbox, "laptop");
    let _connect = laptop.start_connect(&sandbox);
    wait_for_status(
        &laptop.runtime,
        "off: waiting for XWayland at /tmp/.X11-unix/X",
    );
    // Long enough that a watcher retrying on a timer, after 1, 2 and then 4
    // seconds, is in a long wait.
    thread::sleep(Duration::from_millis(3500));
    assert!(
        !Path::new("/tmp/.X11-unix").exists(),
        "something else made /tmp/.X11-unix meanwhile"
    );

    // Xvfb makes the directory, then its socket in it.
    laptop.start_x();
    let up = Instant::now();
    while clipboard_status(&laptop.runtime) != SHARED {
        assert!(
            up.elapsed() < Duration::from_millis(1000),
            "tether did not notice the X server come up: {}",
            clipboard_status(&laptop.runtime)
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn after_xwayland_restarts_copies_cross_both_ways_again() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-restart");
    let mut laptop = Laptop::new(&sandbox, "laptop");
    let on_laptop = laptop.connect(&sandbox);

    // As when GNOME's XWayland ends and comes back.
    laptop.stop_x();
    let deadline = Instant::now() + Duration::from_secs(5);
    while clipboard_status(&laptop.runtime) == SHARED {
        assert!(Instant::now() < deadline, "tether never noticed X end");
        thread::sleep(Duration::from_millis(10));
    }
    laptop.start_x();
    wait_for_status(&laptop.runtime, SHARED);

    let _holder = laptop.copy_as(None, b"after the restart");
    wait_on_server(&sandbox, "text/plain", b"after the restart", Instant::now());
    copy_on_server(&sandbox, None, b"and back");
    laptop.wait_to_paste("and back");
    assert!(
        on_laptop.sends_no_more("Clipboard", 1),
        "{}",
        on_laptop.log()
    );
}

/// An X11 application pasting, step by step, as a test wants it to: asking
/// for the clipboard into windows of its own, and then not taking what it
/// asked for.
mod requestor {
    use std::thread;
    use std::time::{Duration, Instant};

    use x11rb::connection::Connection;
    use x11rb::protocol::Event;
    use x11rb::protocol::xproto::{
        Atom, AtomEnum, ConnectionExt, CreateWindowAux, EventMask, Window, WindowClass,
    };
    use x11rb::rust_connection::RustConnection;
    use x11rb::{COPY_DEPTH_FROM_PARENT, COPY_FROM_PARENT, CURRENT_TIME};

    pub struct Requestor {
        conn: RustConnection,
        root: Window,
        clipboard: Atom,
        property: Atom,
    }

    impl Requestor {
        pub fn new(display: &str) -> Requestor {
            let (conn, screen) = RustConnection::connect(Some(display)).unwrap();
            let root = conn.setup().roots[screen].root;
            let mut requestor = Requestor {
                conn,
                root,
                clipboard: 0,
                property: 0,
            };
            requestor.clipboard = requestor.atom("CLIPBOARD");
            requestor.property = requestor.atom("PASTED");
            requestor
        }

        pub fn atom(&self, name: &str) -> Atom {
            self.conn
                .intern_atom(false, name.as_bytes())
                .unwrap()
                .reply()
                .unwrap()
                .atom
        }

        /// Asks for the clipboard as `target`, into a new window, and
        /// returns the window without waiting for an answer.
        pub fn ask(&self, target: &str) -> Window {
            let target = self.atom(target);
            let window = self.conn.generate_id().unwrap();
            self.conn
                .create_window(
                    COPY_DEPTH_FROM_PARENT,
                    window,
                    self.root,
                    0,
                    0,
                    1,
                    1,
                    0,
                    WindowClass::INPUT_ONLY,
                    COPY_FROM_PARENT,
                    &CreateWindowAux::new(),
                )
                .unwrap();
            self.conn
                .convert_selection(window, self.clipboard, target, self.property, CURRENT_TIME)
                .unwrap();
            self.conn.flush().unwrap();
            window
        }

        /// Waits for the answer to `window`'s ask, and returns the type of
        /// what was put there: `INCR` for a paste that goes in pieces.
        pub fn answer(&self, window: Window) -> Atom {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match self.conn.poll_for_event().unwrap() {
                    Some(Event::SelectionNotify(notify)) if notify.requestor == window => {
                        assert_eq!(notify.property, self.property, "nothing was pasted");
                        return self
                            .conn
                            .get_property(false, window, self.property, AtomEnum::ANY, 0, 0)
                            .unwrap()
                            .reply()
                            .unwrap()
                            .type_;
                    }
                    Some(_) => {}
                    None => {
                        assert!(Instant::now() < deadline, "no answer");
                        thread::sleep(Duration::from_millis(5));
                    }
                }
            }
        }

        /// Whether another client, tether here, is told of anything that
        /// happens to `window`, as of its property changes.
        pub fn watched_by_another(&self, window: Window) -> bool {
            let attributes = self
                .conn
                .get_window_attributes(window)
                .unwrap()
                .reply()
                .unwrap();
            attributes.all_event_masks != EventMask::NO_EVENT
        }
    }
}

#[test]
fn a_paste_given_up_on_by_an_application_that_keeps_its_window_is_let_go() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-abandoned");
    let laptop = Laptop::new(&sandbox, "laptop");
    let _on_laptop = laptop.connect(&sandbox);
    // Over what tether hands over at once, so it goes by INCR.
    let shot = png(3 << 20);
    copy_on_server(&sandbox, Some("image/png"), &shot);
    laptop.wait_to_offer("image/png");

    // Applications that ask for the image, are told its size, and never
    // take a piece, as one that hung or dropped the paste but kept its
    // window.
    let requestor = requestor::Requestor::new(&laptop.display());
    let incr = requestor.atom("INCR");
    let windows: Vec<_> = (0..16)
        .map(|_| {
            let window = requestor.ask("image/png");
            assert_eq!(requestor.answer(window), incr);
            window
        })
        .collect();
    let watched = |window| requestor.watched_by_another(window);
    // Even before any has waited long, so many give up on the first.
    assert!(!watched(windows[0]), "every abandoned paste is held");
    assert!(
        watched(windows[15]),
        "tether does not watch a paste under way"
    );

    // Long after: nothing wakes tether to look, but the next paste lets
    // every one still held go.
    thread::sleep(Duration::from_millis(10_500));
    assert!(laptop.paste_as("image/png") == Some(shot));
    for (n, window) in windows.into_iter().enumerate() {
        assert!(!watched(window), "the paste to window {n} is still held");
    }
}

/// A stand-in X11 application that offers an image by INCR, as a slow one
/// does: its first piece only once tether has given up waiting for it, and
/// another each time the property it wrote to is deleted, for as long as
/// the window it was asked for lives.
mod late_sender {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use x11rb::connection::Connection;
    use x11rb::protocol::Event;
    use x11rb::protocol::xproto::{
        Atom, AtomEnum, ChangeWindowAttributesAux, ConnectionExt, CreateWindowAux, EventMask,
        PropMode, Property, SELECTION_NOTIFY_EVENT, SelectionNotifyEvent, SelectionRequestEvent,
        Window, WindowClass,
    };
    use x11rb::rust_connection::RustConnection;
    use x11rb::wrapper::ConnectionExt as _;
    use x11rb::{COPY_DEPTH_FROM_PARENT, COPY_FROM_PARENT, CURRENT_TIME, NONE};

    /// Longer than tether waits for a piece.
    const LATE: Duration = Duration::from_millis(2500);

    /// Copies on the X server at `display`, and returns once it has written
    /// its late first piece.
    pub fn copy(display: &str) {
        let (conn, screen) = RustConnection::connect(Some(display)).unwrap();
        let conn = Arc::new(conn);
        let atom = |name: &str| {
            conn.intern_atom(false, name.as_bytes())
                .unwrap()
                .reply()
                .unwrap()
                .atom
        };
        let (clipboard, targets, png, incr) = (
            atom("CLIPBOARD"),
            atom("TARGETS"),
            atom("image/png"),
            atom("INCR"),
        );
        let window = conn.generate_id().unwrap();
        conn.create_window(
            COPY_DEPTH_FROM_PARENT,
            window,
            conn.setup().roots[screen].root,
            0,
            0,
            1,
            1,
            0,
            WindowClass::INPUT_ONLY,
            COPY_FROM_PARENT,
            &CreateWindowAux::new(),
        )
        .unwrap();
        conn.set_selection_owner(window, clipboard, CURRENT_TIME)
            .unwrap();
        conn.get_selection_owner(clipboard)
            .unwrap()
            .reply()
            .unwrap();

        let piece = move |conn: &RustConnection, (window, property): (Window, Atom)| {
            // Anything but a piece of what is copied next. A window gone
            // answers with an error, passed over below.
            conn.change_property8(PropMode::REPLACE, window, property, png, &[0xff; 4096])
                .unwrap();
            conn.flush().unwrap();
        };
        let (written, late) = mpsc::channel();
        let sending = Arc::new(AtomicBool::new(false));
        thread::spawn(move || {
            let mut asked = None;
            while let Ok(event) = conn.wait_for_event() {
                match event {
                    Event::SelectionRequest(request) if request.target == targets => {
                        conn.change_property32(
                            PropMode::REPLACE,
                            request.requestor,
                            request.property,
                            AtomEnum::ATOM,
                            &[targets, png],
                        )
                        .unwrap();
                        answer(&conn, &request, request.property);
                    }
                    Event::SelectionRequest(request) if request.target == png => {
                        let to = (request.requestor, request.property);
                        conn.change_window_attributes(
                            request.requestor,
                            &ChangeWindowAttributesAux::new()
                                .event_mask(EventMask::PROPERTY_CHANGE),
                        )
                        .unwrap();
                        conn.change_property32(
                            PropMode::REPLACE,
                            request.requestor,
                            request.property,
                            incr,
                            &[1 << 20],
                        )
                        .unwrap();
                        answer(&conn, &request, request.property);
                        asked = Some(to);
                        let (conn, sending, written) =
                            (Arc::clone(&conn), Arc::clone(&sending), written.clone());
                        thread::spawn(move || {
                            thread::sleep(LATE);
                            piece(&conn, to);
                            // Once the server has it.
                            conn.get_input_focus().unwrap().reply().unwrap();
                            sending.store(true, Ordering::SeqCst);
                            let _ = written.send(());
                        });
                    }
                    Event::SelectionRequest(request) => answer(&conn, &request, NONE),
                    Event::PropertyNotify(notify)
                        if notify.state == Property::DELETE
                            && asked == Some((notify.window, notify.atom))
                            && sending.load(Ordering::SeqCst) =>
                    {
                        piece(&conn, (notify.window, notify.atom));
                    }
                    _ => {}
                }
            }
        });
        late.recv_timeout(Duration::from_secs(10))
            .expect("tether never asked for the image");
    }

    fn answer(conn: &RustConnection, request: &SelectionRequestEvent, property: Atom) {
        let notify = SelectionNotifyEvent {
            response_type: SELECTION_NOTIFY_EVENT,
            sequence: 0,
            time: request.time,
            requestor: request.requestor,
            selection: request.selection,
            target: request.target,
            property,
        };
        conn.send_event(false, request.requestor, EventMask::NO_EVENT, notify)
            .unwrap();
        conn.flush().unwrap();
    }
}

#[test]
fn an_application_handing_over_after_tether_gave_up_does_not_spoil_the_next_copy() {
    if let Some(reason) = missing(&["Xvfb", "xclip"]) {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-late");
    let laptop = Laptop::new(&sandbox, "laptop");
    let _on_laptop = laptop.connect(&sandbox);

    late_sender::copy(&laptop.display());
    // Over the 4 MiB xclip hands over at once, so it comes by INCR, as the
    // late application's pieces would if they still reached tether.
    let shot = png(5 << 20);
    let _holder = laptop.copy_as(Some("image/png"), &shot);
    wait_on_server(&sandbox, "image/png", &shot, Instant::now());
}

/// A headless GNOME: mutter as the Wayland compositor, with XWayland, on a
/// D-Bus of its own, and a virtual keyboard, without which no Wayland
/// application could copy. Killed when dropped, with all it started.
struct Mutter {
    group: Group,
    runtime: PathBuf,
    display: String,
    xauthority: PathBuf,
    /// The keyboard's D-Bus session, which ends when this does.
    keyboard: Child,
}

/// Starts a remote desktop session on mutter's D-Bus, which gives its seat
/// a keyboard once a key is pressed, and holds it until killed.
const KEYBOARD: &str = r#"
from gi.repository import Gio, GLib
bus = Gio.bus_get_sync(Gio.BusType.SESSION)
name = "org.gnome.Mutter.RemoteDesktop"
desktop = Gio.DBusProxy.new_sync(bus, 0, None, name, "/org/gnome/Mutter/RemoteDesktop", name)
path = desktop.call_sync("CreateSession", None, 0, -1).unpack()[0]
session = Gio.DBusProxy.new_sync(bus, 0, None, name, path, name + ".Session")
session.call_sync("Start", None, 0, -1)
for pressed in (True, False):
    session.call_sync("NotifyKeyboardKeycode", GLib.Variant("(ub)", (42, pressed)), 0, -1)
print("ready", flush=True)
GLib.MainLoop().run()
"#;

impl Mutter {
    fn missing() -> Option<String> {
        if let Some(reason) = missing(&[
            "mutter",
            "Xwayland",
            "dbus-daemon",
            "python3",
            "wl-copy",
            "wl-paste",
        ]) {
            return Some(reason);
        }
        let gi = Command::new("python3")
            .args(["-c", "from gi.repository import Gio"])
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        (!gi).then(|| "python3 cannot import gi".into())
    }

    fn start(sandbox: &Sandbox) -> Mutter {
        let runtime = runtime(sandbox, "gnome");
        let bus = format!("unix:path={}", runtime.join("bus").display());
        let display_file = runtime.join("display");
        let log = fs::File::create(runtime.join("mutter.log")).unwrap();
        // The bus, then mutter on it, which runs a program that says the X11
        // display it chose, as a session's programs are told it.
        let script = format!(
            "dbus-daemon --session --nofork --address='{bus}' &\n\
             while [ ! -S '{socket}' ]; do sleep 0.05; done\n\
             exec mutter --headless --wayland --virtual-monitor 640x480 --wayland-display wayland-0 \
             -- sh -c 'echo \"$DISPLAY\" > \"$0\"; exec sleep infinity' '{display}'",
            socket = runtime.join("bus").display(),
            display = display_file.display(),
        );
        let group = Command::new("sh")
            .args(["-c", &script])
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", &sandbox.dir)
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("DBUS_SESSION_BUS_ADDRESS", &bus)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .process_group(0)
            .spawn()
            .unwrap();
        let group = Group(group);
        let deadline = Instant::now() + Duration::from_secs(20);
        let display = loop {
            let display = fs::read_to_string(&display_file).unwrap_or_default();
            if !display.trim().is_empty() {
                break display.trim().to_owned();
            }
            assert!(
                Instant::now() < deadline,
                "mutter did not start: {}",
                fs::read_to_string(runtime.join("mutter.log")).unwrap_or_default()
            );
            thread::sleep(Duration::from_millis(50));
        };
        let xauthority = fs::read_dir(&runtime)
            .unwrap()
            .flatten()
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".mutter-Xwaylandauth")
            })
            .expect("mutter wrote no Xauthority")
            .path();
        let mut keyboard = Command::new("python3")
            .args(["-c", KEYBOARD])
            .env("DBUS_SESSION_BUS_ADDRESS", &bus)
            .stdout(Stdio::piped())
            .process_group(group.0.id() as i32)
            .spawn()
            .unwrap();
        let mut ready = [0u8; 5];
        std::io::Read::read_exact(keyboard.stdout.as_mut().unwrap(), &mut ready).unwrap();
        assert_eq!(&ready, b"ready");
        Mutter {
            group,
            runtime,
            display,
            xauthority,
            keyboard,
        }
    }

    /// A program run in this desktop's session.
    fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.env("XDG_RUNTIME_DIR", &self.runtime)
            .env("WAYLAND_DISPLAY", "wayland-0")
            .env_remove("DISPLAY")
            .process_group(self.group.0.id() as i32);
        cmd
    }

    /// Copies `text` in a Wayland application, holding the clipboard until
    /// something else is copied.
    fn copy(&self, text: &str) -> Holder {
        let mut child = self
            .command("wl-copy")
            .arg("--foreground")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
        Holder(child)
    }

    fn paste(&self) -> String {
        let out = self
            .command("wl-paste")
            .arg("--no-newline")
            .stderr(Stdio::null())
            .output()
            .unwrap();
        stdout(&out)
    }
}

impl Drop for Mutter {
    fn drop(&mut self) {
        // The keyboard with the rest, before it is waited for; the group
        // itself is waited for once dropped.
        // SAFETY: killpg only sends a signal.
        unsafe { libc::killpg(self.group.0.id() as i32, libc::SIGKILL) };
        let _ = self.keyboard.wait();
    }
}

#[test]
fn on_headless_gnome_a_wayland_copy_reaches_the_server_and_a_server_copy_pastes_there() {
    if let Some(reason) = Mutter::missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("x11-mutter");
    let gnome = Mutter::start(&sandbox);
    let on_laptop = start_connect_with(
        &sandbox,
        &gnome.runtime,
        Some(Path::new("wayland-0")),
        &[
            ("DISPLAY", OsStr::new(&gnome.display)),
            ("XAUTHORITY", gnome.xauthority.as_os_str()),
        ],
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while clipboard_status(&gnome.runtime) != SHARED || servers_laptops(&sandbox) != 1 {
        assert!(
            Instant::now() < deadline,
            "not sharing: {:?}\n{}\n{}",
            clipboard_status(&gnome.runtime),
            on_laptop.log(),
            fs::read_to_string(gnome.runtime.join("mutter.log")).unwrap_or_default()
        );
        thread::sleep(Duration::from_millis(50));
    }

    let copied = Instant::now();
    let _holder = gnome.copy("copied in a Wayland app");
    let took = wait_on_server(&sandbox, "text/plain", b"copied in a Wayland app", copied);
    eprintln!("GNOME to server: {took:?}");

    copy_on_server(&sandbox, None, b"hi");
    let deadline = Instant::now() + Duration::from_secs(5);
    while gnome.paste() != "hi" {
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        on_laptop.sends_no_more("Clipboard", 1),
        "it went back to the server: {}",
        on_laptop.log()
    );
}
