//! The server half, run as connect runs it: `tether relay` with the test
//! standing in for the laptop on its stdin and stdout, the hub it starts,
//! and `open` and `status` run against them as an agent on the server would.

mod common;

use std::io::{BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{self, Ack, Clip, Image, Message, Request};
use common::{Sandbox, stderr, stdout};

struct Laptop {
    relay: Child,
    /// `None` once the laptop has disconnected.
    to_relay: Option<ChildStdin>,
    /// Each request the relay forwards, with its id, read on a thread so a
    /// request that never arrives fails the test rather than hanging it.
    from_relay: Receiver<(u64, Request)>,
    /// Each ack to a request this laptop sent, with its id.
    acks: Receiver<(u64, Ack)>,
}

impl Laptop {
    /// A laptop whose tether says `hello`, as the current one does, or none,
    /// as one from before the hello.
    fn start(sandbox: &Sandbox, name: &str, hello: Option<&str>) -> Laptop {
        let mut relay = sandbox
            .tether(&["relay", "--from", name])
            .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut to_relay = relay.stdin.take().unwrap();
        let mut stdout = BufReader::new(relay.stdout.take().unwrap());
        wire::expect_hello(&mut stdout);
        if let Some(hello) = hello {
            writeln!(to_relay, "{hello}").unwrap();
        }
        let (requests, from_relay) = mpsc::channel();
        let (answers, acks) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = wire::Reader::default();
            while let Some(message) = reader.read(&mut stdout) {
                let _ = match message {
                    Message::Request { id, request } => requests.send((id, request)).is_ok(),
                    Message::Ack { id, ack } => answers.send((id, ack)).is_ok(),
                };
            }
        });
        Laptop {
            to_relay: Some(to_relay),
            from_relay,
            acks,
            relay,
        }
    }

    fn connect(sandbox: &Sandbox, name: &str) -> Laptop {
        let laptop = Laptop::start(sandbox, name, Some(wire::HELLO));
        wait_for(|| status(sandbox).contains(name));
        laptop
    }

    /// Reads the next request the relay forwards, as the laptop would.
    fn next_request(&mut self) -> (u64, Request) {
        self.from_relay
            .recv_timeout(Duration::from_secs(5))
            .expect("no request reached this laptop")
    }

    fn has_no_request(&self) -> bool {
        self.from_relay.try_recv().is_err()
    }

    /// Whether no request reaches this laptop for a while, for a check that
    /// something is not sent.
    fn stays_quiet(&self) -> bool {
        self.from_relay
            .recv_timeout(Duration::from_millis(300))
            .is_err()
    }

    /// Reads the next clip the server sends, and acks it.
    fn next_clip(&mut self) -> Clip {
        match self.next_request() {
            (id, Request::Clipboard { clip }) => {
                self.ack(id, Ack::default());
                clip
            }
            (_, other) => panic!("expected a clip, got {other:?}"),
        }
    }

    /// Sends the server what this laptop copied, on the clipboard stream as
    /// tether does, and returns its ack.
    fn copy(&mut self, id: u64, clip: Clip) -> Ack {
        self.request_on(wire::CLIPBOARD, id, Request::Clipboard { clip })
    }

    /// Sends the server the bytes of an image this laptop copied, on the
    /// bulk stream as tether does, and returns its ack.
    fn upload(&mut self, id: u64, bytes: &[u8]) -> Ack {
        let request = Request::Image {
            hash: *blake3::hash(bytes).as_bytes(),
            data: bytes.to_vec(),
        };
        self.request_on(wire::BULK, id, request)
    }

    /// Asks the server for an image's bytes, as a paste on this laptop does.
    fn fetch(&mut self, id: u64, hash: [u8; 32]) -> Ack {
        self.request_on(wire::BULK, id, Request::Fetch { hash })
    }

    fn ack(&mut self, id: u64, ack: Ack) {
        self.send(&Message::Ack { id, ack });
    }

    /// Sends the server a request, as the laptop would, and returns its ack.
    fn request(&mut self, id: u64, request: Request) -> Ack {
        self.request_on(wire::CONTROL, id, request)
    }

    fn request_on(&mut self, stream: u8, id: u64, request: Request) -> Ack {
        let message = Message::Request { id, request };
        self.to_relay
            .as_mut()
            .unwrap()
            .write_all(&wire::frame_on(stream, &message))
            .unwrap();
        let (acked, ack) = self
            .acks
            .recv_timeout(Duration::from_secs(5))
            .expect("the server did not answer this laptop");
        assert_eq!(acked, id);
        ack
    }

    fn send(&mut self, message: &Message) {
        self.to_relay
            .as_mut()
            .unwrap()
            .write_all(&wire::frame(message))
            .unwrap();
    }

    /// The laptop going away closes the relay's stdin.
    fn disconnect(mut self) {
        drop(self.to_relay.take());
        self.relay.wait().unwrap();
    }
}

impl Drop for Laptop {
    /// Stops the relay even when the test failed before disconnecting it.
    fn drop(&mut self) {
        let _ = self.relay.kill();
        let _ = self.relay.wait();
    }
}

fn failed(reason: &str) -> Ack {
    Ack {
        error: Some(reason.into()),
        ..Ack::default()
    }
}

/// A sandbox whose systemctl fails, as where there is no user systemd, so
/// the relay starts the hub as a process of its own and never reaches the
/// real systemd.
fn sandbox(test: &str) -> Sandbox {
    let sandbox = Sandbox::new(test);
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    sandbox.fake("systemctl", "exit 1");
    sandbox
}

fn run(sandbox: &Sandbox, args: &[&str]) -> std::process::Output {
    sandbox
        .tether(args)
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .output()
        .unwrap()
}

fn status(sandbox: &Sandbox) -> String {
    stdout(&run(sandbox, &["status"]))
}

fn wait_for(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "timed out");
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn open_reaches_the_laptop_and_exits_0_on_its_ack() {
    let sandbox = sandbox("relay-open");
    let mut laptop = Laptop::connect(&sandbox, "mac");

    let open = {
        let sandbox_dir = sandbox.dir.clone();
        let mut cmd = sandbox.tether(&["open", "http://localhost:5173/"]);
        cmd.env("XDG_RUNTIME_DIR", sandbox_dir.join("run"));
        thread::spawn(move || cmd.output().unwrap())
    };
    let (id, request) = laptop.next_request();
    assert_eq!(
        request,
        Request::Open {
            url: "http://localhost:5173/".into()
        }
    );
    laptop.ack(id, Ack::default());

    let out = open.join().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    laptop.disconnect();
}

#[test]
fn open_reports_the_laptops_reason_when_it_fails() {
    let sandbox = sandbox("relay-open-fails");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let open = {
        let mut cmd = sandbox.tether(&["open", "http://localhost:5173/"]);
        cmd.env("XDG_RUNTIME_DIR", sandbox.dir.join("run"));
        thread::spawn(move || cmd.output().unwrap())
    };
    let (id, _) = laptop.next_request();
    laptop.ack(id, failed("no browser installed"));
    let out = open.join().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), "tether: no browser installed\n");
    laptop.disconnect();
}

#[test]
fn open_gives_up_on_a_laptop_that_does_not_answer() {
    let sandbox = sandbox("relay-open-silent");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let started = Instant::now();
    let out = run(&sandbox, &["open", "http://localhost:5173/"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), "tether: the laptop did not answer\n");
    assert!(started.elapsed() < Duration::from_secs(4));
    laptop.next_request();
    laptop.disconnect();
}

#[test]
fn with_no_laptop_open_and_status_exit_1_so_callers_fall_back() {
    let sandbox = sandbox("relay-none");
    let out = run(&sandbox, &["open", "http://localhost:5173/"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), "tether: no browser connected\n");

    let out = run(&sandbox, &["status"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).starts_with("tether: no laptop connected"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn open_refuses_anything_but_a_web_url_before_reaching_the_laptop() {
    let sandbox = sandbox("relay-file-url");
    let out = run(&sandbox, &["open", "file:///etc/passwd"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("only http and https"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn the_newest_laptop_gets_the_tabs_and_the_older_one_takes_over_when_it_leaves() {
    let sandbox = sandbox("relay-replace");
    let mut older = Laptop::connect(&sandbox, "linux-laptop");
    let mut newer = Laptop::connect(&sandbox, "mac");
    assert!(status(&sandbox).starts_with("connected: mac,"));
    open_on(&sandbox, &mut newer, "http://localhost:5173/");
    assert!(older.has_no_request(), "the older laptop got the tab too");

    newer.disconnect();
    wait_for(|| status(&sandbox).starts_with("connected: linux-laptop,"));
    open_on(&sandbox, &mut older, "http://localhost:3000/");
    older.disconnect();
    wait_for(|| run(&sandbox, &["status"]).status.code() == Some(1));
}

#[test]
fn two_laptops_stay_connected_at_once_and_status_lists_both() {
    let sandbox = sandbox("relay-two");
    let mut older = Laptop::connect(&sandbox, "linux-laptop");
    let mut newer = Laptop::connect(&sandbox, "mac");

    let out = run(&sandbox, &["status"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    assert_eq!(lines.len(), 3, "{report}");
    assert!(lines[0].starts_with("connected: mac, for "), "{report}");
    assert!(
        lines[1].starts_with("connected: linux-laptop, for "),
        "{report}"
    );
    assert!(
        lines[2].starts_with("clipboard on this server: "),
        "{report}"
    );
    // Each reaches the server while the other is connected.
    assert_eq!(older.request(1, Request::Ping), Ack::default());
    assert_eq!(newer.request(1, Request::Ping), Ack::default());
    older.disconnect();
    newer.disconnect();
}

// Linux-only, as Sandbox::processes is.
#[cfg(target_os = "linux")]
#[test]
fn once_every_laptop_has_left_no_tether_is_left_running() {
    let sandbox = sandbox("relay-hub-exits");
    let older = Laptop::connect(&sandbox, "linux-laptop");
    let newer = Laptop::connect(&sandbox, "mac");
    // Two relays and the hub they share.
    assert_eq!(sandbox.processes().len(), 3, "{:?}", sandbox.processes());

    newer.disconnect();
    older.disconnect();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !sandbox.processes().is_empty() {
        assert!(Instant::now() < deadline, "the hub is still running");
        thread::sleep(Duration::from_millis(100));
    }
}

// macOS has no systemd, so there the relay never tries it.
#[cfg(not(target_os = "macos"))]
#[test]
fn the_relay_starts_the_hub_through_systemds_socket_when_it_can() {
    let sandbox = sandbox("relay-hub-systemd");
    let exe = std::fs::canonicalize(env!("CARGO_BIN_EXE_tether")).unwrap();
    // Starting the socket starts the hub, as its first connection would.
    sandbox.fake(
        "systemctl",
        &format!(
            r#"case "$*" in *"start tether-hub.socket"*) '{}' hub </dev/null >/dev/null 2>&1 & ;; esac"#,
            exe.display()
        ),
    );
    let first = Laptop::connect(&sandbox, "linux-laptop");
    // A later relay finds the hub running.
    let second = Laptop::connect(&sandbox, "mac");
    assert_eq!(
        sandbox.calls("systemctl"),
        "--user daemon-reload\n--user start tether-hub.socket\n"
    );

    let units = sandbox.dir.join(".config/systemd/user");
    let socket = std::fs::read_to_string(units.join("tether-hub.socket")).unwrap();
    let listen = format!(
        "\nListenStream={}\n",
        sandbox.dir.join("run/tether.sock").display()
    );
    assert!(socket.contains(&listen), "{socket}");
    let service = std::fs::read_to_string(units.join("tether-hub.service")).unwrap();
    let exec = format!("\nExecStart=\"{}\" hub\n", exe.display());
    assert!(service.contains(&exec), "{service}");
    second.disconnect();
    first.disconnect();
}

/// Runs `open` on the server and checks `laptop` is the one it reached.
fn open_on(sandbox: &Sandbox, laptop: &mut Laptop, url: &str) {
    let open = {
        let mut cmd = sandbox.tether(&["open", url]);
        cmd.env("XDG_RUNTIME_DIR", sandbox.dir.join("run"));
        thread::spawn(move || cmd.output().unwrap())
    };
    let (id, request) = laptop.next_request();
    assert_eq!(request, Request::Open { url: url.into() });
    laptop.ack(id, Ack::default());
    let out = open.join().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
}

#[test]
fn notify_sends_its_words_as_one_message() {
    let sandbox = sandbox("relay-notify");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let notify = {
        let mut cmd = sandbox.tether(&["notify", "build", "finished:", "ok"]);
        cmd.env("XDG_RUNTIME_DIR", sandbox.dir.join("run"));
        thread::spawn(move || cmd.output().unwrap())
    };
    let (id, request) = laptop.next_request();
    assert_eq!(
        request,
        Request::Notify {
            text: "build finished: ok".into()
        }
    );
    laptop.ack(id, Ack::default());
    let out = notify.join().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    laptop.disconnect();
}

/// Runs `bench` with a one-second window against `laptop`, which answers
/// each request at once, reporting `laptop_cpu_us` for each usage request in
/// turn. With `notify`, a `tether notify` crosses the link inside the window.
fn bench(
    sandbox: &Sandbox,
    laptop: &mut Laptop,
    laptop_cpu_us: [u64; 2],
    notify: bool,
) -> std::process::Output {
    let bench = {
        let mut cmd = sandbox.tether(&["bench", "--window", "1"]);
        cmd.env("XDG_RUNTIME_DIR", sandbox.dir.join("run"));
        thread::spawn(move || cmd.output().unwrap())
    };
    let mut usages = laptop_cpu_us.into_iter();
    while !bench.is_finished() {
        let Ok((id, request)) = laptop.from_relay.recv_timeout(Duration::from_millis(100)) else {
            continue;
        };
        match request {
            Request::Usage => {
                laptop.ack(
                    id,
                    Ack {
                        laptop_cpu_us: Some(usages.next().expect("more than two usage requests")),
                        ..Ack::default()
                    },
                );
                if notify && usages.len() == 1 {
                    let mut cmd = sandbox.tether(&["notify", "build finished"]);
                    cmd.env("XDG_RUNTIME_DIR", sandbox.dir.join("run"));
                    thread::spawn(move || cmd.output().unwrap());
                }
            }
            Request::Notify { .. } | Request::Ping => laptop.ack(id, Ack::default()),
            Request::Sample => laptop.ack(
                id,
                Ack {
                    image: Some(sample()),
                    ..Ack::default()
                },
            ),
            other => panic!("unexpected request {other:?}"),
        }
    }
    bench.join().unwrap()
}

/// What tether on a laptop sends `bench` to time a screenshot: 1 MB of
/// BLAKE3's output, which the hub checks.
fn sample() -> Vec<u8> {
    let mut bytes = vec![0; 1_000_000];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    bytes
}

#[test]
fn bench_prints_each_budget_with_its_measure_and_passes_an_idle_link() {
    let sandbox = sandbox("relay-bench");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let out = bench(&sandbox, &mut laptop, [5_000, 5_000], false);
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    let names = [
        "round trip",
        "laptop cpu",
        "server cpu",
        "idle messages",
        "screenshot",
        "mirror save",
        "mirror use",
    ];
    assert_eq!(lines.len(), names.len(), "{report}");
    for (line, name) in lines.iter().zip(names) {
        assert!(line.starts_with(name), "{report}");
        assert!(line.contains("budget"), "{report}");
    }
    // An idle link meets each budget but the screenshot's, which is not
    // judged here: 1 MB takes a debug build half its second, which a
    // machine busy with every other test can push over. That it was timed,
    // whole, is what is checked.
    for line in &lines[..4] {
        assert!(line.ends_with(" ok"), "{report}");
    }
    assert!(lines[1].contains("0.00% idle"), "{report}");
    assert!(lines[3].contains(" 0 B a minute"), "{report}");
    assert!(lines[4].contains("1 MB in "), "{report}");
    assert!(lines[4].contains("budget 1000.0 ms"), "{report}");
    // No laptop has the mirror on, so there is no save to time, and the
    // mirror's use is reported, not judged.
    assert!(lines[5].contains("off on every laptop"), "{report}");
    assert!(lines[5].ends_with(" -"), "{report}");
    assert!(lines[6].contains("0.00% cpu, 0 B a minute"), "{report}");
    assert!(lines[6].ends_with(" -"), "{report}");
    // It exits 0 exactly when every budget is met.
    assert_eq!(
        out.status.success(),
        lines[4].ends_with(" ok"),
        "{report}{}",
        stderr(&out)
    );
    laptop.disconnect();
}

#[test]
fn bench_fails_when_a_budget_is_over() {
    let sandbox = sandbox("relay-bench-busy");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    // A whole second of CPU over a one-second window.
    let out = bench(&sandbox, &mut laptop, [0, 1_000_000], false);
    assert_eq!(out.status.code(), Some(1));
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    assert!(lines[1].starts_with("laptop cpu"), "{report}");
    assert!(lines[1].ends_with(" FAIL"), "{report}");
    for line in [lines[0], lines[2], lines[3]] {
        assert!(line.ends_with(" ok"), "{report}");
    }
    // The screenshot's budget, timed on a debug build, may fail with it on
    // a busy machine, as the test above says.
    let failed = lines.iter().filter(|line| line.ends_with(" FAIL")).count();
    assert_eq!(
        stderr(&out),
        format!("tether: {failed} of 5 budgets failed\n"),
        "{report}"
    );
    laptop.disconnect();
}

#[test]
fn bench_counts_tethers_messages_that_cross_an_idle_link() {
    let sandbox = sandbox("relay-bench-chatter");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let out = bench(&sandbox, &mut laptop, [0, 0], true);
    assert_eq!(out.status.code(), Some(1));
    let report = stdout(&out);
    let messages = report.lines().nth(3).unwrap();
    assert!(messages.starts_with("idle messages"), "{report}");
    assert!(messages.ends_with(" FAIL"), "{report}");
    laptop.disconnect();
}

#[test]
fn bench_with_no_laptop_exits_1_and_says_so() {
    let sandbox = sandbox("relay-bench-none");
    let out = run(&sandbox, &["bench"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), "tether: no laptop connected\n");
}

/// Starts a relay for a laptop whose tether says `hello`, or none, which
/// cannot talk to this one, and checks the relay stays for the laptop's
/// proxy while `status` names `upgrade` as the side to upgrade and `open`
/// fails with the same reason.
fn mismatched(test: &str, hello: Option<&str>, upgrade: &str) {
    let sandbox = sandbox(test);
    let mut laptop = Laptop::start(&sandbox, "mac", hello);
    // Given up on after a few seconds without a hello.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !status(&sandbox).contains("mac") {
        assert!(Instant::now() < deadline, "timed out");
        thread::sleep(Duration::from_millis(50));
    }
    let out = run(&sandbox, &["status"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    assert!(lines[0].starts_with("connected: mac, for "), "{report}");
    assert!(
        lines[1].ends_with(&format!("upgrade tether on {upgrade}")),
        "{report}"
    );

    let out = run(&sandbox, &["open", "http://localhost:5173/"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), format!("tether: {}\n", lines[1]));
    assert!(laptop.has_no_request());
    assert!(laptop.relay.try_wait().unwrap().is_none(), "the relay left");
    laptop.disconnect();
}

#[test]
fn a_laptop_with_an_older_tether_keeps_its_relay_and_status_names_it() {
    mismatched("relay-old-laptop", None, "mac");
}

#[test]
fn a_laptop_with_a_newer_tether_keeps_its_relay_and_status_names_the_server() {
    mismatched(
        "relay-new-laptop",
        Some(r#"{"type":"hello","version":7}"#),
        "this server",
    );
}

/// The pid of the sandbox's hub, if one is running.
#[cfg(target_os = "linux")]
fn hub_pid(sandbox: &Sandbox) -> Option<i32> {
    sandbox.processes().into_iter().find(|pid| {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .is_ok_and(|cmdline| cmdline.split(|&b| b == 0).any(|arg| arg == b"hub"))
    })
}

// Linux-only, as Sandbox::processes is.
#[cfg(target_os = "linux")]
#[test]
fn after_an_upgrade_the_next_laptop_to_connect_moves_every_laptop_to_the_new_hub() {
    let sandbox = sandbox("relay-upgrade");
    sandbox.install_tether();
    let _mac = Laptop::connect(&sandbox, "mac");
    let old_hub = hub_pid(&sandbox).expect("no hub running");

    sandbox.install_tether();
    let _linux = Laptop::connect(&sandbox, "linux-laptop");
    wait_for(|| {
        let status = status(&sandbox);
        status.contains("mac") && status.contains("linux-laptop")
    });
    let new_hub = hub_pid(&sandbox).expect("no hub running");
    assert_ne!(
        new_hub, old_hub,
        "the hub from before the upgrade still runs"
    );
}

fn clip(origin: &str, stamp: u64, text: &str) -> Clip {
    Clip {
        origin: origin.into(),
        stamp,
        packed: false,
        data: text.into(),
        image: None,
    }
}

#[test]
fn a_copy_on_one_laptop_reaches_every_other_laptop_and_not_its_own() {
    let sandbox = sandbox("relay-clipboard");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let mut laptop = Laptop::connect(&sandbox, "laptop");
    let mut mac = Laptop::connect(&sandbox, "mac");

    let copied = clip("desktop", 1_000, "cargo test --locked");
    assert_eq!(desktop.copy(1, copied.clone()), Ack::default());
    assert_eq!(laptop.next_clip(), copied);
    assert_eq!(mac.next_clip(), copied);
    assert!(desktop.stays_quiet(), "the copy came back to the desktop");

    // And the other way.
    let copied = clip("laptop", 2_000, "https://example.com/");
    assert_eq!(laptop.copy(1, copied.clone()), Ack::default());
    assert_eq!(desktop.next_clip(), copied);
    assert_eq!(mac.next_clip(), copied);
    assert!(laptop.stays_quiet(), "the copy came back to the laptop");
}

#[test]
fn the_hub_passes_on_only_a_copy_newer_than_the_one_it_holds() {
    let sandbox = sandbox("relay-clipboard-newest");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let mut laptop = Laptop::connect(&sandbox, "laptop");

    let newer = clip("desktop", 2_000, "newer");
    desktop.copy(1, newer.clone());
    assert_eq!(laptop.next_clip(), newer);
    // Copied on the laptop before the desktop's copy reached it, so older:
    // the desktop keeps its newer one, and the laptop gets nothing back.
    assert_eq!(desktop.copy(2, clip("desktop", 2_500, "x")), Ack::default());
    assert_eq!(laptop.next_clip().data, b"x");
    assert_eq!(
        laptop.copy(1, clip("laptop", 2_400, "older")),
        Ack::default()
    );
    assert!(desktop.stays_quiet(), "the older copy replaced a newer one");
    // In the same millisecond, the origin decides, the same on every machine.
    let tie = clip("laptop", 2_500, "tie");
    laptop.copy(2, tie.clone());
    assert_eq!(desktop.next_clip(), tie);
}

#[test]
fn a_laptop_that_joins_gets_the_item_last_copied() {
    let sandbox = sandbox("relay-clipboard-join");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let copied = clip("desktop", 5_000, "copied before the laptop joined");
    assert_eq!(desktop.copy(1, copied.clone()), Ack::default());

    let mut laptop = Laptop::connect(&sandbox, "laptop");
    assert_eq!(laptop.next_clip(), copied);
    assert!(desktop.stays_quiet(), "the copy came back to the desktop");
}

/// An image as a laptop copies it: its header, and no text.
fn image_clip(origin: &str, stamp: u64, mime: &str, bytes: &[u8]) -> Clip {
    Clip {
        image: Some(Image {
            hash: *blake3::hash(bytes).as_bytes(),
            mime: mime.into(),
            size: bytes.len() as u64,
        }),
        ..clip(origin, stamp, "")
    }
}

/// Not a real PNG, which nothing here decodes, but starting as one does.
fn png(fill: u8) -> Vec<u8> {
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.resize(200 * 1024, fill);
    png
}

/// A server whose relays run the tether installed in its `bin`, which is
/// first on PATH, as `~/.local/bin` is, so they link the clipboard
/// stand-ins there.
fn server(test: &str) -> Sandbox {
    let sandbox = sandbox(test);
    sandbox.install_tether();
    sandbox
}

/// A clipboard tool run on the server, with no display, as the server has
/// none.
fn tool(sandbox: &Sandbox, name: &str, args: &[&str]) -> std::process::Command {
    let mut cmd = std::process::Command::new(sandbox.dir.join("bin").join(name));
    cmd.args(args)
        .env("HOME", &sandbox.dir)
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .env_remove("XDG_CACHE_HOME")
        .env_remove("WAYLAND_DISPLAY")
        .env_remove("DISPLAY");
    cmd
}

/// Runs a clipboard tool on the server, with `input` on its stdin.
fn run_tool(sandbox: &Sandbox, name: &str, args: &[&str], input: &[u8]) -> std::process::Output {
    let mut child = tool(sandbox, name, args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

/// What a clipboard tool on the server writes to stdout, failing on an
/// error.
fn paste(sandbox: &Sandbox, name: &str, args: &[&str]) -> Vec<u8> {
    let out = run_tool(sandbox, name, args, b"");
    assert!(out.status.success(), "{name} {args:?}: {}", stderr(&out));
    out.stdout
}

#[test]
fn an_image_copied_on_a_laptop_pastes_on_the_server_and_reaches_the_others_as_a_header() {
    let sandbox = server("relay-image");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let mut mac = Laptop::connect(&sandbox, "mac");

    let shot = png(1);
    let copied = image_clip("desktop", 1_000, "image/png", &shot);
    // The server holds no bytes for it yet, so asks for them.
    assert!(desktop.copy(1, copied.clone()).missing);
    assert!(mac.stays_quiet(), "the image went out before its bytes");
    assert_eq!(desktop.upload(2, &shot), Ack::default());
    assert_eq!(desktop.copy(3, copied.clone()), Ack::default());
    assert_eq!(mac.next_clip(), copied);

    // Claude Code on the server pastes it so.
    assert_eq!(
        paste(
            &sandbox,
            "xclip",
            &["-selection", "clipboard", "-o", "-t", "TARGETS"]
        ),
        b"TARGETS\nimage/png\n"
    );
    assert_eq!(
        paste(
            &sandbox,
            "xclip",
            &["-selection", "clipboard", "-o", "-t", "image/png"]
        ),
        shot
    );
    assert_eq!(
        paste(&sandbox, "wl-paste", &["--list-types"]),
        b"image/png\n"
    );
    assert_eq!(paste(&sandbox, "wl-paste", &["--type", "image/png"]), shot);
    // By the generic name, as wl-paste takes one.
    assert_eq!(paste(&sandbox, "wl-paste", &["-t", "image"]), shot);
    // Asked for no type, the image comes as it is, with no newline after it
    // as text has.
    assert!(
        paste(&sandbox, "wl-paste", &[]) == shot,
        "the image came changed"
    );
    let out = run_tool(&sandbox, "wl-paste", &["--type", "text/plain"], b"");
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("holds no text/plain"),
        "{}",
        stderr(&out)
    );

    // Another laptop fetches it only when it is pasted there.
    let hash = copied.image.unwrap().hash;
    assert_eq!(mac.fetch(1, hash).image, Some(shot));
}

#[test]
fn an_image_the_server_holds_is_not_sent_again_when_copied_again() {
    let sandbox = server("relay-image-again");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let mut mac = Laptop::connect(&sandbox, "mac");

    let shot = png(2);
    assert!(
        desktop
            .copy(1, image_clip("desktop", 1_000, "image/png", &shot))
            .missing
    );
    desktop.upload(2, &shot);
    desktop.copy(3, image_clip("desktop", 1_000, "image/png", &shot));
    mac.next_clip();
    desktop.copy(4, clip("desktop", 2_000, "between"));
    mac.next_clip();

    let again = image_clip("desktop", 3_000, "image/png", &shot);
    assert_eq!(desktop.copy(5, again.clone()), Ack::default(), "sent twice");
    assert_eq!(mac.next_clip(), again);
    assert_eq!(paste(&sandbox, "wl-paste", &["--type", "image/png"]), shot);
}

#[test]
fn an_upload_whose_bytes_do_not_match_its_hash_is_refused() {
    let sandbox = server("relay-image-forged");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let forged = Request::Image {
        hash: *blake3::hash(b"one image").as_bytes(),
        data: b"another".to_vec(),
    };
    let ack = desktop.request_on(wire::BULK, 1, forged);
    assert!(
        ack.error
            .is_some_and(|reason| reason.contains("do not match"))
    );
    assert!(
        desktop
            .copy(2, image_clip("desktop", 1_000, "image/png", b"one image"))
            .missing
    );
}

#[test]
fn text_and_images_copied_on_the_server_reach_every_laptop() {
    let sandbox = server("relay-server-copy");
    let mut desktop = Laptop::connect(&sandbox, "desktop");
    let mut mac = Laptop::connect(&sandbox, "mac");

    let out = run_tool(&sandbox, "wl-copy", &[], b"hi\n");
    assert!(out.status.success(), "{}", stderr(&out));
    for laptop in [&mut desktop, &mut mac] {
        let clip = laptop.next_clip();
        assert_eq!((clip.data.as_slice(), clip.image), (&b"hi\n"[..], None));
    }
    // With a newline of its own after it, as wl-paste adds.
    assert_eq!(paste(&sandbox, "wl-paste", &[]), b"hi\n\n");
    assert_eq!(paste(&sandbox, "xclip", &["-sel", "c", "-o"]), b"hi\n");

    // An image, told by its bytes, as wl-copy does; xclip names its type.
    let shot = png(3);
    let out = run_tool(&sandbox, "wl-copy", &[], &shot);
    assert!(out.status.success(), "{}", stderr(&out));
    let header = desktop.next_clip().image.expect("no image");
    assert_eq!(
        (header.mime.as_str(), header.size),
        ("image/png", shot.len() as u64)
    );
    assert_eq!(mac.next_clip().image, Some(header.clone()));
    assert_eq!(desktop.fetch(1, header.hash).image, Some(shot));

    let out = run_tool(
        &sandbox,
        "xclip",
        &["-selection", "clipboard", "-t", "image/jpeg"],
        b"\xff\xd8\xffjpeg",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(desktop.next_clip().image.unwrap().mime, "image/jpeg");
    assert_eq!(
        paste(
            &sandbox,
            "xclip",
            &["-selection", "clipboard", "-o", "-t", "TARGETS"]
        ),
        b"TARGETS\nimage/jpeg\n"
    );
}

// Linux-only, as Sandbox::processes is.
#[cfg(target_os = "linux")]
#[test]
fn with_no_machine_connected_the_stand_ins_say_so_at_once() {
    let sandbox = server("relay-standins-alone");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    // Connected, with nothing copied yet.
    let out = run_tool(&sandbox, "wl-paste", &[], b"");
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stderr(&out), "wl-paste: nothing is copied\n");

    let alone = || {
        for (name, args) in [
            ("wl-paste", &[][..]),
            ("wl-paste", &["--list-types"][..]),
            (
                "xclip",
                &["-selection", "clipboard", "-o", "-t", "TARGETS"][..],
            ),
            ("wl-copy", &["hi"][..]),
        ] {
            let started = Instant::now();
            let out = run_tool(&sandbox, name, args, b"");
            assert_eq!(out.status.code(), Some(1), "{name} {args:?}");
            assert_eq!(
                stderr(&out),
                format!("{name}: no machine is connected to tether\n")
            );
            assert!(started.elapsed() < Duration::from_secs(2));
        }
    };

    // The hub answers itself in the moment it stays after the last laptop,
    // as does one systemd starts for the stand-in's connection. That moment
    // is short, and on a loaded machine can pass before the stand-ins are
    // done, so with a hub that left, it is tried again with a new one.
    for attempt in 1.. {
        let hub = hub_pid(&sandbox).expect("no hub");
        laptop.disconnect();
        wait_for(|| run(&sandbox, &["status"]).status.code() == Some(1));
        alone();
        if hub_pid(&sandbox) == Some(hub) {
            break;
        }
        assert!(attempt < 5, "the hub never stayed to answer the stand-ins");
        wait_for(|| sandbox.processes().is_empty());
        laptop = Laptop::connect(&sandbox, "mac");
    }
    // And with no hub at all.
    wait_for(|| sandbox.processes().is_empty());
    alone();
}

#[test]
fn the_relay_links_the_stand_ins_next_to_tether_and_leaves_a_real_tool_there() {
    let sandbox = server("relay-standins-installed");
    sandbox.fake("wl-copy", "exit 0");
    let _laptop = Laptop::connect(&sandbox, "mac");
    let bin = sandbox.dir.join("bin");
    for name in ["wl-paste", "xclip"] {
        assert_eq!(
            std::fs::read_link(bin.join(name)).unwrap(),
            std::path::Path::new("tether"),
            "{name}"
        );
    }
    assert!(
        std::fs::symlink_metadata(bin.join("wl-copy"))
            .unwrap()
            .is_file(),
        "a real wl-copy was replaced"
    );
}

#[test]
fn with_a_live_display_the_stand_ins_run_the_real_tools() {
    let sandbox = server("relay-standins-hand-over");
    let _laptop = Laptop::connect(&sandbox, "mac");
    // The real tools, after the stand-ins on PATH.
    let real = sandbox.dir.join("real");
    std::fs::create_dir_all(&real).unwrap();
    for name in ["wl-paste", "xclip"] {
        let script = real.join(name);
        std::fs::write(&script, format!("#!/bin/sh\necho \"real {name} $*\"\n")).unwrap();
        std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
    }
    let path = format!("{}:{}", sandbox.dir.join("bin").display(), real.display());
    let run = |name: &str, args: &[&str], display: (&str, &str)| {
        let out = tool(&sandbox, name, args)
            .env("PATH", &path)
            .env(display.0, display.1)
            .output()
            .unwrap();
        (stdout(&out), stderr(&out))
    };

    let _desktop =
        std::os::unix::net::UnixListener::bind(sandbox.dir.join("run/wayland-7")).unwrap();
    let wayland = ["--list-types"];
    assert_eq!(
        run("wl-paste", &wayland, ("WAYLAND_DISPLAY", "wayland-7")),
        ("real wl-paste --list-types\n".into(), String::new())
    );
    // A display that is gone is no desktop: the stand-in answers.
    assert_eq!(
        run("wl-paste", &wayland, ("WAYLAND_DISPLAY", "wayland-8")),
        (String::new(), "wl-paste: nothing is copied\n".into())
    );

    let xclip = ["-selection", "clipboard", "-o"];
    let x = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = x.local_addr().unwrap();
    let display = format!("127.0.0.1:{}", address.port() - 6000);
    assert_eq!(
        run("xclip", &xclip, ("DISPLAY", &display)),
        ("real xclip -selection clipboard -o\n".into(), String::new())
    );
    drop(x);
    // A process another test forked while the listener was open holds it
    // open until it execs.
    wait_for(|| std::net::TcpStream::connect(address).is_err());
    assert_eq!(
        run("xclip", &xclip, ("DISPLAY", &display)),
        (String::new(), "xclip: nothing is copied\n".into())
    );
}

#[test]
fn a_stand_in_never_hands_over_to_another_tethers_stand_in() {
    let sandbox = server("relay-standins-two-tethers");
    let _laptop = Laptop::connect(&sandbox, "mac");
    // A second tether, with its own stand-in, later on PATH, as one
    // installed another way would be.
    let other = sandbox.dir.join("other");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::copy(env!("CARGO_BIN_EXE_tether"), other.join("tether")).unwrap();
    std::os::unix::fs::symlink("tether", other.join("wl-paste")).unwrap();
    let path = format!("{}:{}", sandbox.dir.join("bin").display(), other.display());
    let _desktop =
        std::os::unix::net::UnixListener::bind(sandbox.dir.join("run/wayland-7")).unwrap();

    let mut child = tool(&sandbox, "wl-paste", &["--list-types"])
        .env("PATH", &path)
        .env("WAYLAND_DISPLAY", "wayland-7")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the stand-ins handed over to each other without end");
        }
        thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("no wl-paste other than tether's stand-in"),
        "{}",
        stderr(&out)
    );
}

/// The stand-ins' line in `tether status` on the server, run with `path` as
/// the shell's PATH.
fn standins_status(sandbox: &Sandbox, path: &str) -> String {
    let out = sandbox
        .tether(&["status"])
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let line = report.lines().last().unwrap_or_default();
    line.strip_prefix("clipboard on this server: ")
        .unwrap_or_else(|| panic!("no stand-ins line: {report}"))
        .to_owned()
}

/// The server's `bin`, where its tether is, and PATH with it first, then
/// the system's, as `~/.local/bin` comes first.
fn bin_first(sandbox: &Sandbox) -> (std::path::PathBuf, String) {
    let bin = std::fs::canonicalize(sandbox.dir.join("bin")).unwrap();
    let first = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    (bin, first)
}

#[test]
fn status_on_the_server_says_where_the_stand_ins_are_or_what_comes_before_them() {
    let sandbox = server("relay-standins-status");
    let _laptop = Laptop::connect(&sandbox, "mac");
    let (bin, first) = bin_first(&sandbox);
    assert_eq!(
        standins_status(&sandbox, &first),
        format!(
            "wl-paste, wl-copy and xclip are tether's, in {}",
            bin.display()
        )
    );

    // A real tool earlier on PATH is what a paste runs.
    let real = sandbox.dir.join("real");
    std::fs::create_dir_all(&real).unwrap();
    let xclip = real.join("xclip");
    std::fs::write(&xclip, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&xclip, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    assert_eq!(
        standins_status(&sandbox, &format!("{}:{first}", real.display())),
        format!("{} comes before tether's xclip on PATH", xclip.display())
    );
    assert_eq!(
        standins_status(&sandbox, &std::env::var("PATH").unwrap()),
        format!(
            "the stand-ins in {} are unused, as it is not on PATH",
            bin.display()
        )
    );
}

/// Makes a directory read-only until dropped, even when the test fails, so
/// the sandbox can still be removed.
struct ReadOnly<'a>(&'a std::path::Path);

impl<'a> ReadOnly<'a> {
    fn new(dir: &'a std::path::Path) -> ReadOnly<'a> {
        std::fs::set_permissions(dir, std::os::unix::fs::PermissionsExt::from_mode(0o555)).unwrap();
        ReadOnly(dir)
    }
}

impl Drop for ReadOnly<'_> {
    fn drop(&mut self) {
        let _ =
            std::fs::set_permissions(self.0, std::os::unix::fs::PermissionsExt::from_mode(0o755));
    }
}

#[test]
fn status_on_the_server_says_why_a_stand_in_was_not_linked() {
    let sandbox = server("relay-standins-unlinked");
    let _laptop = Laptop::connect(&sandbox, "mac");
    let (bin, first) = bin_first(&sandbox);
    // Links the relay could not make, as where tether is installed in a
    // directory this user cannot write to.
    std::fs::remove_file(bin.join("wl-paste")).unwrap();
    std::fs::remove_file(bin.join("xclip")).unwrap();
    assert_eq!(
        standins_status(&sandbox, &first),
        format!(
            "no stand-in for wl-paste, xclip: tether relay links them in {} when that is on its PATH",
            bin.display()
        )
    );
    assert_eq!(
        standins_status(&sandbox, &std::env::var("PATH").unwrap()),
        format!(
            "no stand-in for wl-paste, xclip: {} is not on PATH",
            bin.display()
        )
    );
    std::fs::write(bin.join("xclip"), "").unwrap();
    assert_eq!(
        standins_status(&sandbox, &first),
        format!(
            "no stand-in for wl-paste, xclip: {} is another program",
            bin.join("xclip").display()
        )
    );
    std::fs::remove_file(bin.join("xclip")).unwrap();
    // Root may write anywhere, so there is nothing to see as root.
    // SAFETY: geteuid only reads this process's user.
    if unsafe { libc::geteuid() } != 0 {
        let _read_only = ReadOnly::new(&bin);
        assert_eq!(
            standins_status(&sandbox, &first),
            format!(
                "no stand-in for wl-paste, xclip: {} is not writable",
                bin.display()
            )
        );
    }
}
