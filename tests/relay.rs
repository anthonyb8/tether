//! The server half, run as connect runs it: `tether relay` with the test
//! standing in for the laptop on its stdin and stdout, and `open` and
//! `status` run against it as an agent on the server would.

mod common;

use std::io::{BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{self, Ack, Message, Request};
use common::{Sandbox, stderr, stdout};

struct Laptop {
    relay: Child,
    to_relay: ChildStdin,
    /// Each request the relay forwards, with its id, read on a thread so a
    /// request that never arrives fails the test rather than hanging it.
    from_relay: Receiver<(u64, Request)>,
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
        thread::spawn(move || {
            while let Some(message) = wire::read(&mut stdout) {
                if let Message::Request { id, request } = message {
                    let _ = requests.send((id, request));
                }
            }
        });
        Laptop {
            to_relay,
            from_relay,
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

    fn ack(&mut self, id: u64, ack: Ack) {
        self.to_relay
            .write_all(&wire::frame(&Message::Ack { id, ack }))
            .unwrap();
    }

    /// The laptop going away closes the relay's stdin.
    fn disconnect(mut self) {
        drop(self.to_relay);
        self.relay.wait().unwrap();
    }
}

fn failed(reason: &str) -> Ack {
    Ack {
        error: Some(reason.into()),
        ..Ack::default()
    }
}

fn sandbox(test: &str) -> Sandbox {
    let sandbox = Sandbox::new(test);
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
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
        Some(r#"{"type":"hello","version":3}"#),
        "this server",
    );
}
