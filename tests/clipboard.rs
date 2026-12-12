//! The shared clipboard end to end, on the real data-control protocol: two
//! machines, each a headless sway with its own `tether connect`, joined
//! through stand-in ssh to one hub, as two desktops and a server are. Text
//! copied with wl-copy on one is pasted with wl-paste on the other.
//!
//! Needs `sway`, `wl-copy` and `wl-paste` on PATH, as the Linux CI job
//! installs them; without them each test says so and passes.

#![cfg(target_os = "linux")]

mod common;

use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::{Sandbox, stdout};

/// Why these tests cannot run here, if they cannot.
fn missing() -> Option<String> {
    let missing: Vec<&str> = ["sway", "wl-copy", "wl-paste"]
        .into_iter()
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

/// A headless sway, its runtime directory its own, killed with every
/// program the test ran against it, even when the test fails.
struct Sway {
    child: Child,
    runtime: PathBuf,
    socket: PathBuf,
}

impl Sway {
    fn start(sandbox: &Sandbox, name: &str) -> Sway {
        let runtime = sandbox.dir.join(name);
        fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
        let config = runtime.join("config");
        fs::write(&config, "xwayland disable\n").unwrap();
        let log = fs::File::create(runtime.join("sway.log")).unwrap();
        let child = Command::new("sway")
            .arg("-c")
            .arg(&config)
            .env_remove("WAYLAND_DISPLAY")
            .env_remove("DISPLAY")
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("WLR_BACKENDS", "headless")
            .env("WLR_LIBINPUT_NO_DEVICES", "1")
            .env("WLR_RENDERER", "pixman")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            // A group of its own, which the clipboard programs join, so one
            // kill stops them all.
            .process_group(0)
            .spawn()
            .unwrap();
        let mut sway = Sway {
            child,
            socket: PathBuf::new(),
            runtime,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        sway.socket = loop {
            let socket = fs::read_dir(&sway.runtime)
                .unwrap()
                .flatten()
                .find(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name.starts_with("wayland-") && !name.ends_with(".lock")
                });
            if let Some(socket) = socket {
                break socket.path();
            }
            assert!(
                Instant::now() < deadline,
                "sway did not start: {}",
                fs::read_to_string(sway.runtime.join("sway.log")).unwrap_or_default()
            );
            thread::sleep(Duration::from_millis(50));
        };
        sway
    }

    /// A program run against this sway, as one in its session would be.
    fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.env("XDG_RUNTIME_DIR", &self.runtime)
            .env("WAYLAND_DISPLAY", &self.socket)
            .process_group(self.child.id() as i32);
        cmd
    }

    /// Copies `text` as an application does, holding the clipboard until
    /// something else is copied, which ends it.
    fn copy(&self, text: &str) -> Copied {
        self.copy_as(None, text.as_bytes())
    }

    /// Copies `bytes` as `mime`, as a screenshot tool copies an image.
    fn copy_as(&self, mime: Option<&str>, bytes: &[u8]) -> Copied {
        let mut command = self.command("wl-copy");
        if let Some(mime) = mime {
            command.args(["--type", mime]);
        }
        let mut child = command
            .arg("--foreground")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // On stdin, as a long text is over what one argument may be.
        child.stdin.take().unwrap().write_all(bytes).unwrap();
        Copied(child)
    }

    /// What pastes here as `mime`.
    fn paste_as(&self, mime: &str) -> Vec<u8> {
        let out = self
            .command("wl-paste")
            .args(["--type", mime])
            .stderr(Stdio::null())
            .output()
            .unwrap();
        out.stdout
    }

    /// Waits for the clipboard here to offer `mime`.
    fn wait_to_offer(&self, mime: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let out = self
                .command("wl-paste")
                .arg("--list-types")
                .output()
                .unwrap();
            if stdout(&out).lines().any(|offered| offered == mime) {
                return;
            }
            assert!(Instant::now() < deadline, "{mime} never offered here");
            thread::sleep(Duration::from_millis(10));
        }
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

    /// Waits for `text` to paste here, and returns how long it took.
    fn wait_to_paste(&self, text: &str, since: Instant) -> Duration {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if self.paste() == text {
                return since.elapsed();
            }
            assert!(
                Instant::now() < deadline,
                "the {} bytes copied never pasted here",
                text.len()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Sway {
    fn drop(&mut self) {
        // SAFETY: killpg only sends a signal.
        unsafe { libc::killpg(self.child.id() as i32, libc::SIGKILL) };
        let _ = self.child.wait();
    }
}

/// A wl-copy holding the clipboard, killed when dropped.
struct Copied(Child);

impl Copied {
    fn holds_the_clipboard(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }
}

impl Drop for Copied {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A machine's `tether connect`, killed when dropped. Its relay and the hub
/// run with the sandbox's runtime directory, so the sandbox kills those.
struct Connect {
    child: Child,
    /// Every frame it sent and received, shown when the test fails.
    log: PathBuf,
}

impl Connect {
    /// How many requests of `kind`, such as `Fetch`, this machine's tether
    /// sent the server, from the frames it logged; the log holds the
    /// relay's too, which ssh passes on.
    fn sent(&self, kind: &str) -> usize {
        let request = format!("request: {kind} {{");
        self.log()
            .lines()
            .filter(|line| line.starts_with("tether laptop: sent ") && line.contains(&request))
            .count()
    }

    /// Whether this machine's tether sends no more than `count` requests of
    /// `kind` for a while, for a check that something is not sent, which
    /// would come from a thread of its own some time after the copy.
    fn sends_no_more(&self, kind: &str, count: usize) -> bool {
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if self.sent(kind) > count {
                return false;
            }
            thread::sleep(Duration::from_millis(20));
        }
        self.sent(kind) == count
    }

    fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Connect {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            eprintln!(
                "{}:\n{}",
                self.log.display(),
                fs::read_to_string(&self.log).unwrap_or_default()
            );
        }
    }
}

/// A sandbox whose ssh runs the relay right here, against the sandbox's
/// hub, as the real one runs it on the server.
fn server(test: &str) -> Sandbox {
    let sandbox = Sandbox::new(test);
    fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    sandbox.install_tether();
    sandbox.fake("systemctl", "exit 1");
    sandbox.fake(
        "ssh",
        &format!(
            "export XDG_RUNTIME_DIR='{}'\nfor remote; do :; done\neval \"$remote\"",
            sandbox.dir.join("run").display()
        ),
    );
    sandbox
}

/// Starts `tether connect` on the machine whose desktop is `sway`, with a
/// runtime directory of its own, and waits until it is linked to the server
/// as the `linked`th machine and watching the clipboard.
fn connect(sandbox: &Sandbox, sway: &Sway, linked: usize) -> Connect {
    let runtime = sway.runtime.join("tether");
    fs::create_dir_all(&runtime).unwrap();
    let connect = start_connect(sandbox, &runtime, Some(&sway.socket));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = clipboard_status(&runtime);
        if status.starts_with("shared") && servers_laptops(sandbox) == linked {
            return connect;
        }
        assert!(
            Instant::now() < deadline,
            "not linked and watching: {status:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

/// Starts `tether connect` with `runtime` as its runtime directory, and the
/// desktop at `display`, or none named.
fn start_connect(sandbox: &Sandbox, runtime: &Path, display: Option<&Path>) -> Connect {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let log = runtime.join("connect.log");
    let mut cmd = sandbox.tether(&["connect", "--foreground"]);
    cmd.env("TETHER_PORT", port.to_string())
        .env("XDG_RUNTIME_DIR", runtime)
        .env_remove("WAYLAND_DISPLAY")
        .env("TETHER_DEBUG", "1")
        .stderr(fs::File::create(&log).unwrap());
    if let Some(display) = display {
        cmd.env("WAYLAND_DISPLAY", display);
    }
    Connect {
        child: cmd.spawn().unwrap(),
        log,
    }
}

/// What the watcher of the connect with `runtime` last recorded.
fn clipboard_status(runtime: &Path) -> String {
    fs::read_to_string(runtime.join("tether-clipboard")).unwrap_or_default()
}

/// Waits for the watcher of the connect with `runtime` to record a status
/// that starts with `prefix`, and returns it.
fn wait_for_status(runtime: &Path, prefix: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = clipboard_status(runtime);
        if status.starts_with(prefix) {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "the clipboard never said {prefix:?}: {status:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn servers_laptops(sandbox: &Sandbox) -> usize {
    let out = sandbox
        .tether(&["status"])
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .output()
        .unwrap();
    stdout(&out)
        .lines()
        .filter(|line| line.starts_with("connected: "))
        .count()
}

#[test]
fn text_copied_on_one_machine_pastes_on_the_other_both_ways_and_crosses_once() {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("clipboard-sway");
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let _on_desktop = connect(&sandbox, &desktop, 1);
    let _on_laptop = connect(&sandbox, &laptop, 2);

    let copied = Instant::now();
    let mut holder = desktop.copy("cargo test --locked");
    let took = laptop.wait_to_paste("cargo test --locked", copied);
    eprintln!("desktop to laptop: {took:?}");
    // Had the laptop sent it back, tether would have taken the desktop's
    // clipboard over from wl-copy, which would have ended.
    thread::sleep(Duration::from_millis(500));
    assert!(
        holder.holds_the_clipboard(),
        "the copy came back to the desktop"
    );
    assert_eq!(desktop.paste(), "cargo test --locked");

    let copied = Instant::now();
    let mut holder = laptop.copy("https://example.com/ünïcode");
    let took = desktop.wait_to_paste("https://example.com/ünïcode", copied);
    eprintln!("laptop to desktop: {took:?}");
    thread::sleep(Duration::from_millis(500));
    assert!(
        holder.holds_the_clipboard(),
        "the copy came back to the laptop"
    );
}

#[test]
fn a_long_text_crosses_whole() {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("clipboard-sway-long");
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let _on_desktop = connect(&sandbox, &desktop, 1);
    let _on_laptop = connect(&sandbox, &laptop, 2);

    // Compressed on the way, and over a frame's 64 KiB before that.
    let long: String = (0..20_000).map(|i| format!("line {i}\n")).collect();
    let _holder = desktop.copy(&long);
    laptop.wait_to_paste(&long, Instant::now());
}

/// A stand-in for a desktop without data-control, such as GNOME: it answers
/// the Wayland requests tether makes to list what a desktop offers, offering
/// a seat and nothing else, and counts the connections made to it.
struct Gnome {
    connections: Arc<AtomicUsize>,
}

impl Gnome {
    fn listen(socket: &Path) -> Gnome {
        let listener = UnixListener::bind(socket).unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&connections);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                counted.fetch_add(1, Ordering::SeqCst);
                thread::spawn(move || Gnome::answer(stream));
            }
        });
        Gnome { connections }
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Answers one client until it leaves.
    fn answer(mut stream: UnixStream) {
        const DISPLAY: u32 = 1;
        loop {
            let mut head = [0u8; 8];
            if stream.read_exact(&mut head).is_err() {
                return;
            }
            let object = u32::from_ne_bytes(head[..4].try_into().unwrap());
            let word = u32::from_ne_bytes(head[4..].try_into().unwrap());
            let (size, opcode) = ((word >> 16) as usize, word & 0xffff);
            let mut body = vec![0u8; size - 8];
            if stream.read_exact(&mut body).is_err() {
                return;
            }
            let new_id = || u32::from_ne_bytes(body[..4].try_into().unwrap());
            let reply = match (object, opcode) {
                // wl_display.get_registry: wl_registry.global for the seat.
                (DISPLAY, 1) => {
                    let mut args = 1u32.to_ne_bytes().to_vec();
                    args.extend(wire_string("wl_seat"));
                    args.extend(7u32.to_ne_bytes());
                    event(new_id(), 0, &args)
                }
                // wl_display.sync: wl_callback.done, then wl_display.delete_id.
                (DISPLAY, 0) => {
                    let mut reply = event(new_id(), 0, &0u32.to_ne_bytes());
                    reply.extend(event(DISPLAY, 1, &new_id().to_ne_bytes()));
                    reply
                }
                _ => continue,
            };
            if stream.write_all(&reply).is_err() {
                return;
            }
        }
    }
}

/// A Wayland event on `object`.
fn event(object: u32, opcode: u32, args: &[u8]) -> Vec<u8> {
    let mut message = object.to_ne_bytes().to_vec();
    message.extend((((8 + args.len() as u32) << 16) | opcode).to_ne_bytes());
    message.extend(args);
    message
}

/// A string as Wayland sends one: its length with the NUL, then it, padded
/// to 4 bytes.
fn wire_string(text: &str) -> Vec<u8> {
    let mut bytes = ((text.len() + 1) as u32).to_ne_bytes().to_vec();
    bytes.extend(text.as_bytes());
    bytes.push(0);
    while !bytes.len().is_multiple_of(4) {
        bytes.push(0);
    }
    bytes
}

/// A runtime directory for a machine with no real desktop.
fn runtime(sandbox: &Sandbox, name: &str) -> PathBuf {
    let runtime = sandbox.dir.join(name);
    fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
    runtime
}

#[test]
fn a_desktop_without_data_control_is_asked_once_and_status_says_why() {
    let sandbox = server("clipboard-no-data-control");
    let runtime = runtime(&sandbox, "gnome");
    let gnome = Gnome::listen(&runtime.join("wayland-0"));
    let _connect = start_connect(&sandbox, &runtime, Some(Path::new("wayland-0")));

    wait_for_status(
        &runtime,
        "off: the desktop does not offer the data-control protocol",
    );
    // Asking again could only get the same answer: the first retry would
    // come after a second, the next two after that.
    thread::sleep(Duration::from_millis(3500));
    assert_eq!(gnome.connections(), 1, "tether asked the desktop again");

    let out = sandbox
        .tether(&["clipboard", "status"])
        .env("XDG_RUNTIME_DIR", &runtime)
        .output()
        .unwrap();
    assert!(
        stdout(&out)
            .starts_with("clipboard: off: the desktop does not offer the data-control protocol"),
        "{}",
        stdout(&out)
    );
}

#[test]
fn a_connect_started_before_the_desktop_reaches_it_as_soon_as_it_is_up() {
    let sandbox = server("clipboard-before-desktop");
    let runtime = runtime(&sandbox, "login");
    // At login, before the desktop has said where it is.
    let _connect = start_connect(&sandbox, &runtime, None);
    wait_for_status(&runtime, "off: waiting for a Wayland desktop");
    // Long enough that a watcher retrying on a timer, after 1, 2 and then 4
    // seconds, is in a long wait.
    thread::sleep(Duration::from_millis(3500));

    let up = Instant::now();
    let gnome = Gnome::listen(&runtime.join("wayland-0"));
    while gnome.connections() == 0 {
        assert!(
            up.elapsed() < Duration::from_millis(500),
            "tether did not notice the desktop come up"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// A stand-in password manager: copies through data-control, as a real one
/// does through the desktop, offering text and `x-kde-passwordManagerHint`.
mod password_manager {
    use std::fs::File;
    use std::io::Write;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::path::Path;
    use std::thread;

    use wayland_client::globals::{GlobalListContents, registry_queue_init};
    use wayland_client::protocol::{wl_registry, wl_seat};
    use wayland_client::{Connection, Dispatch, QueueHandle, event_created_child};
    use wayland_protocols_wlr::data_control::v1::client::{
        zwlr_data_control_device_v1 as device, zwlr_data_control_manager_v1 as manager,
        zwlr_data_control_offer_v1 as offer, zwlr_data_control_source_v1 as source,
    };

    const HINT: &str = "x-kde-passwordManagerHint";

    /// How it answers a read of its hint.
    #[derive(Clone, Copy)]
    pub enum Hint {
        /// `secret`, as KeePassXC does.
        Secret,
        /// Never, as a password manager that hangs does.
        Stalls,
    }

    struct Copy {
        text: &'static str,
        hint: Hint,
        /// Hint reads it holds open without answering, even once something
        /// else is copied, as a hung application would.
        stalled: Vec<OwnedFd>,
    }

    /// Copies `text` on the desktop at `socket`, holding the clipboard until
    /// something else is copied, and runs until the desktop goes.
    pub fn copy(socket: &Path, text: &'static str, hint: Hint) {
        let conn = Connection::from_socket(UnixStream::connect(socket).unwrap()).unwrap();
        let (globals, mut queue) = registry_queue_init::<Copy>(&conn).unwrap();
        let qh = queue.handle();
        let seat: wl_seat::WlSeat = globals.bind(&qh, 1..=1, ()).unwrap();
        let manager: manager::ZwlrDataControlManagerV1 = globals.bind(&qh, 1..=1, ()).unwrap();
        let device = manager.get_data_device(&seat, &qh, ());
        let source = manager.create_data_source(&qh, ());
        source.offer("text/plain;charset=utf-8".into());
        source.offer(HINT.into());
        device.set_selection(Some(&source));
        conn.flush().unwrap();
        let mut copy = Copy {
            text,
            hint,
            stalled: Vec::new(),
        };
        thread::spawn(move || while queue.blocking_dispatch(&mut copy).is_ok() {});
    }

    impl Dispatch<source::ZwlrDataControlSourceV1, ()> for Copy {
        fn event(
            copy: &mut Self,
            _: &source::ZwlrDataControlSourceV1,
            event: source::Event,
            _: &(),
            _: &Connection,
            _: &QueueHandle<Self>,
        ) {
            // Being cancelled, when something else is copied, changes
            // nothing: a stalled read stays stalled.
            if let source::Event::Send { mime_type, fd } = event {
                match (mime_type == HINT, copy.hint) {
                    (true, Hint::Stalls) => copy.stalled.push(fd),
                    (true, Hint::Secret) => {
                        let _ = File::from(fd).write_all(b"secret");
                    }
                    (false, _) => {
                        let _ = File::from(fd).write_all(copy.text.as_bytes());
                    }
                }
            }
        }
    }

    impl Dispatch<device::ZwlrDataControlDeviceV1, ()> for Copy {
        fn event(
            _: &mut Self,
            _: &device::ZwlrDataControlDeviceV1,
            _: device::Event,
            _: &(),
            _: &Connection,
            _: &QueueHandle<Self>,
        ) {
        }

        event_created_child!(Copy, device::ZwlrDataControlDeviceV1, [
            device::EVT_DATA_OFFER_OPCODE => (offer::ZwlrDataControlOfferV1, ()),
        ]);
    }

    /// The objects it holds but has no use for the events of.
    macro_rules! ignore {
        ($($object:ty, $data:ty;)*) => {$(
            impl Dispatch<$object, $data> for Copy {
                fn event(
                    _: &mut Self,
                    _: &$object,
                    _: <$object as wayland_client::Proxy>::Event,
                    _: &$data,
                    _: &Connection,
                    _: &QueueHandle<Self>,
                ) {
                }
            }
        )*};
    }

    ignore! {
        wl_registry::WlRegistry, GlobalListContents;
        wl_seat::WlSeat, ();
        manager::ZwlrDataControlManagerV1, ();
        offer::ZwlrDataControlOfferV1, ();
    }
}

/// Copies a password with `hint` on one machine, and checks it never pastes
/// on the other, and that a copy after it still crosses.
fn a_password_stays(test: &str, hint: password_manager::Hint) {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server(test);
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let _on_desktop = connect(&sandbox, &desktop, 1);
    let _on_laptop = connect(&sandbox, &laptop, 2);

    password_manager::copy(&desktop.socket, "hunter2", hint);
    assert_eq!(desktop.paste(), "hunter2");
    // Past the 2 s tether gives an application to hand over what it offers,
    // and the moment a copy takes to cross.
    thread::sleep(Duration::from_millis(3000));
    assert_ne!(laptop.paste(), "hunter2", "the password crossed");

    let _holder = desktop.copy("not a secret");
    laptop.wait_to_paste("not a secret", Instant::now());
}

#[test]
fn a_copy_a_password_manager_marks_secret_stays_on_its_machine() {
    a_password_stays("clipboard-secret", password_manager::Hint::Secret);
}

#[test]
fn a_copy_whose_secret_hint_cannot_be_read_stays_on_its_machine() {
    a_password_stays("clipboard-secret-stalls", password_manager::Hint::Stalls);
}

#[test]
fn while_paused_copies_stay_on_the_machine_until_resume() {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("clipboard-pause");
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let _on_desktop = connect(&sandbox, &desktop, 1);
    let _on_laptop = connect(&sandbox, &laptop, 2);
    let on_desktop = |action: &str| {
        let out = sandbox
            .tether(&["clipboard", action])
            .env("XDG_RUNTIME_DIR", desktop.runtime.join("tether"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", common::stderr(&out));
    };

    on_desktop("pause");
    let _holder = desktop.copy("kept here");
    thread::sleep(Duration::from_millis(1000));
    assert_ne!(laptop.paste(), "kept here", "a copy crossed while paused");

    on_desktop("resume");
    let _holder = desktop.copy("shared again");
    laptop.wait_to_paste("shared again", Instant::now());
}

/// Not a real PNG, which nothing here decodes, but starting as one does.
fn png(len: usize) -> Vec<u8> {
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.extend((0..len as u32).map(|i| (i % 251) as u8));
    png
}

/// What the server's `xclip` stand-in pastes as `mime`, as Claude Code
/// there pastes on Ctrl+V.
fn paste_on_server(sandbox: &Sandbox, mime: &str) -> Vec<u8> {
    let out = Command::new(sandbox.dir.join("bin/xclip"))
        .args(["-selection", "clipboard", "-o", "-t", mime])
        .env("HOME", &sandbox.dir)
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .env_remove("XDG_CACHE_HOME")
        .env_remove("DISPLAY")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", common::stderr(&out));
    out.stdout
}

#[test]
fn an_image_copied_on_one_machine_pastes_on_the_other_and_on_the_server_crossing_once() {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("clipboard-image");
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let on_desktop = connect(&sandbox, &desktop, 1);
    let on_laptop = connect(&sandbox, &laptop, 2);

    let shot = png(300 * 1024);
    let mut holder = desktop.copy_as(Some("image/png"), &shot);
    laptop.wait_to_offer("image/png");
    // The server got its bytes as it was copied; the laptop only its header.
    assert_eq!(paste_on_server(&sandbox, "image/png"), shot);
    assert!(
        on_laptop.sends_no_more("Fetch", 0),
        "fetched before it was pasted: {}",
        on_laptop.log()
    );
    assert_eq!(laptop.paste_as("image/png"), shot);
    assert_eq!(laptop.paste_as("image/png"), shot);
    assert_eq!(on_laptop.sent("Fetch"), 1, "{}", on_laptop.log());
    assert!(
        holder.holds_the_clipboard(),
        "the image came back to the desktop"
    );

    // Copied again after something else, it crosses neither way again.
    let _holder = desktop.copy("in between");
    laptop.wait_to_paste("in between", Instant::now());
    let _holder = desktop.copy_as(Some("image/png"), &shot);
    laptop.wait_to_offer("image/png");
    assert_eq!(laptop.paste_as("image/png"), shot);
    assert!(on_desktop.sends_no_more("Image", 1), "{}", on_desktop.log());
    assert_eq!(on_laptop.sent("Fetch"), 1, "{}", on_laptop.log());
}

#[test]
fn an_image_too_large_to_share_stays_and_the_next_copy_still_crosses() {
    if let Some(reason) = missing() {
        eprintln!("skipped: {reason}");
        return;
    }
    let sandbox = server("clipboard-image-large");
    let desktop = Sway::start(&sandbox, "desktop");
    let laptop = Sway::start(&sandbox, "laptop");
    let on_desktop = connect(&sandbox, &desktop, 1);
    let _on_laptop = connect(&sandbox, &laptop, 2);

    let _holder = desktop.copy_as(Some("image/png"), &png(65 << 20));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !on_desktop.log().contains("too large to share") {
        assert!(Instant::now() < deadline, "{}", on_desktop.log());
        thread::sleep(Duration::from_millis(50));
    }
    let _holder = desktop.copy("after the large one");
    laptop.wait_to_paste("after the large one", Instant::now());
    // Only the text was sent: neither the image nor its header.
    assert!(
        on_desktop.sends_no_more("Clipboard", 1),
        "{}",
        on_desktop.log()
    );
    assert_eq!(on_desktop.sent("Image"), 0, "{}", on_desktop.log());
}
