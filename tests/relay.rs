//! The server half, run as connect runs it: `tether relay` with the test
//! standing in for the laptop on its stdin and stdout, the hub it starts,
//! and `open` and `status` run against them as an agent on the server would.

mod common;

use std::io::{BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{self, Ack, Clip, Message, Request};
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
        let message = Message::Request {
            id,
            request: Request::Clipboard { clip },
        };
        self.to_relay
            .as_mut()
            .unwrap()
            .write_all(&wire::frame_on(wire::CLIPBOARD, &message))
            .unwrap();
        let (acked, ack) = self
            .acks
            .recv_timeout(Duration::from_secs(5))
            .expect("the server did not answer this laptop");
        assert_eq!(acked, id);
        ack
    }

    fn ack(&mut self, id: u64, ack: Ack) {
        self.send(&Message::Ack { id, ack });
    }

    /// Sends the server a request, as the laptop would, and returns its ack.
    fn request(&mut self, id: u64, request: Request) -> Ack {
        self.send(&Message::Request { id, request });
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
    assert_eq!(lines.len(), 2, "{report}");
    assert!(lines[0].starts_with("connected: mac, for "), "{report}");
    assert!(
        lines[1].starts_with("connected: linux-laptop, for "),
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
            other => panic!("unexpected request {other:?}"),
        }
    }
    bench.join().unwrap()
}

#[test]
fn bench_prints_each_budget_with_its_measure_and_passes_an_idle_link() {
    let sandbox = sandbox("relay-bench");
    let mut laptop = Laptop::connect(&sandbox, "mac");
    let out = bench(&sandbox, &mut laptop, [5_000, 5_000], false);
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    let names = ["round trip", "laptop cpu", "server cpu", "idle messages"];
    assert_eq!(lines.len(), names.len(), "{report}");
    for (line, name) in lines.iter().zip(names) {
        assert!(line.starts_with(name), "{report}");
        assert!(line.contains("budget"), "{report}");
        assert!(line.ends_with(" ok"), "{report}");
    }
    assert!(lines[1].contains("0.00% idle"), "{report}");
    assert!(lines[3].contains(" 0 B a minute"), "{report}");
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
    let laptop_cpu = report.lines().nth(1).unwrap();
    assert!(laptop_cpu.starts_with("laptop cpu"), "{report}");
    assert!(laptop_cpu.ends_with(" FAIL"), "{report}");
    assert_eq!(stderr(&out), "tether: 1 of 4 budgets failed\n");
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
        Some(r#"{"type":"hello","version":4}"#),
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
