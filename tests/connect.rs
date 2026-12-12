//! `connect`, run as a user runs it, against a stand-in `ssh`.

mod common;

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use common::wire::{self, Ack, Message, Request};
use common::{Sandbox, stderr, stdout};

/// An ssh whose relay says hello after a shell profile's greeting, sends
/// each request in `requests` with ids from 1, and records all the laptop
/// sends it in the returned file, keeping its end of the link open as a
/// relay does.
fn relay_ssh(sandbox: &Sandbox, requests: &[Request]) -> PathBuf {
    let frames: Vec<u8> = requests
        .iter()
        .zip(1..)
        .flat_map(|(request, id)| {
            wire::frame(&Message::Request {
                id,
                request: request.clone(),
            })
        })
        .collect();
    let to_laptop = sandbox.dir.join("to-laptop");
    std::fs::write(&to_laptop, frames).unwrap();
    let from_laptop = sandbox.dir.join("from-laptop");
    sandbox.fake(
        "ssh",
        &format!(
            "echo 'welcome from a noisy .bashrc'\necho '{}'\ncat '{}'\ncat > '{}'",
            wire::HELLO,
            to_laptop.display(),
            from_laptop.display()
        ),
    );
    from_laptop
}

/// Waits up to 5 seconds for the laptop to have sent its hello and `count`
/// acks, and returns the acks it sent after its hello, none without one. It
/// never fails, so a test kills its
/// connect before checking them: a connect left running would retry with the
/// real ssh once the sandbox is gone.
fn acks(from_laptop: &Path, count: usize) -> Vec<Message> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sent = std::fs::read(from_laptop).unwrap_or_default();
        let mut reader = BufReader::new(sent.as_slice());
        let mut hello = String::new();
        let _ = reader.read_line(&mut hello);
        let acks: Vec<Message> = if hello.trim_end() == wire::HELLO {
            {
                let mut frames = wire::Reader::default();
                std::iter::from_fn(|| frames.read(&mut reader)).collect()
            }
        } else {
            Vec::new()
        };
        if acks.len() >= count || Instant::now() >= deadline {
            return acks;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn ack(id: u64) -> Message {
    Message::Ack {
        id,
        ack: Ack::default(),
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn connect_runs_the_socks_proxy_and_reconnects_when_it_drops() {
    let sandbox = Sandbox::new("connect-reconnect");
    // An ssh whose connection drops at once.
    sandbox.fake("ssh", "exit 255");
    let port = free_port().to_string();
    let mut child = sandbox
        .tether(&["connect", "--foreground", "devbox"])
        .env("TETHER_PORT", &port)
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while sandbox.calls("ssh").lines().count() < 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    let calls = sandbox.calls("ssh");
    assert!(calls.lines().count() >= 2, "did not reconnect: {calls:?}");
    let first = calls.lines().next().unwrap();
    assert!(first.contains(&format!("-D 127.0.0.1:{port}")), "{first}");
    assert!(first.contains("ExitOnForwardFailure=yes"), "{first}");
    assert!(
        first.ends_with("devbox") || first.contains(" devbox "),
        "{first}"
    );
}

#[test]
fn connect_refuses_a_proxy_port_already_in_use() {
    let sandbox = Sandbox::new("connect-busy");
    sandbox.fake("ssh", "exit 255");
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port().to_string();

    let out = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", &port)
        .output()
        .unwrap();

    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains(&format!("127.0.0.1:{port} is in use")),
        "{}",
        stderr(&out)
    );
    assert_eq!(sandbox.calls("ssh"), "");
}

#[test]
fn connect_takes_the_host_from_the_config_file() {
    let sandbox = Sandbox::new("connect-config");
    sandbox.fake("ssh", "exit 255");
    std::fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    let port = free_port();
    sandbox.write(
        ".config/tether/config.toml",
        &format!("host = \"from-config\"\nport = {port}\n"),
    );
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while sandbox.calls("ssh").is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let calls = sandbox.calls("ssh");
    assert!(calls.contains(&format!("-D 127.0.0.1:{port}")), "{calls}");
    assert!(calls.contains("from-config"), "{calls}");
}

#[test]
fn connect_opens_what_the_server_asks_and_acks_it() {
    let sandbox = Sandbox::new("connect-open");
    let from_laptop = relay_ssh(
        &sandbox,
        &[Request::Open {
            url: "http://localhost:5173/".into(),
        }],
    );
    sandbox.fake("chromium", "");
    let port = free_port();
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", port.to_string())
        .spawn()
        .unwrap();
    let acks = acks(&from_laptop, 1);
    child.kill().unwrap();
    child.wait().unwrap();

    // The tether profile, proxied with localhost included, at the URL.
    let launched = sandbox.calls("chromium");
    let profile = sandbox.dir.join(".config/tether/chromium");
    assert!(
        launched.starts_with(&format!("--user-data-dir={}", profile.display())),
        "{launched}"
    );
    assert!(
        launched.contains(&format!("--proxy-server=socks5://127.0.0.1:{port}")),
        "{launched}"
    );
    assert!(
        launched.contains("--proxy-bypass-list=<-loopback>"),
        "{launched}"
    );
    assert!(
        launched.ends_with(" http://localhost:5173/\n"),
        "{launched}"
    );
    assert_eq!(acks, [ack(1)]);
}

#[test]
fn connect_keeps_the_proxy_when_the_server_has_no_tether() {
    let sandbox = Sandbox::new("connect-no-relay");
    // A server without tether: the remote shell cannot find it.
    sandbox.fake(
        "ssh",
        r#"case "$*" in *"tether relay"*) exit 127 ;; *) exit 255 ;; esac"#,
    );
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", free_port().to_string())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while sandbox.calls("ssh").lines().count() < 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    child.kill().unwrap();
    let out = child.wait_with_output().unwrap();

    let calls = sandbox.calls("ssh");
    let second = calls.lines().nth(1).expect("did not retry");
    assert!(second.starts_with("-N "), "{second}");
    assert!(!second.contains("relay"), "{second}");
    assert!(
        stderr(&out).contains("tether is not installed on server"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn browser_opens_the_profile_through_a_running_connect() {
    let sandbox = Sandbox::new("browser-running");
    sandbox.fake("ssh", "exit 255");
    sandbox.fake("systemctl", "exit 1");
    sandbox.fake("launchctl", "exit 1");
    sandbox.fake("chromium", "");
    // A connect already holding the proxy port.
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = proxy.local_addr().unwrap().port();

    let out = sandbox
        .tether(&["browser"])
        .env("TETHER_PORT", port.to_string())
        .output()
        .unwrap();

    assert!(out.status.success(), "{}", stderr(&out));
    let manager = sandbox.calls("systemctl") + &sandbox.calls("launchctl");
    assert!(
        !manager.contains("restart") && !manager.contains("bootstrap"),
        "started the background connect: {manager}"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while sandbox.calls("chromium").is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    let launched = sandbox.calls("chromium");
    assert!(
        launched.contains(&format!("--proxy-server=socks5://127.0.0.1:{port}")),
        "{launched}"
    );
}

#[test]
fn connect_shows_the_servers_notification_and_acks_it() {
    let sandbox = Sandbox::new("connect-notify");
    let from_laptop = relay_ssh(
        &sandbox,
        &[Request::Notify {
            text: "tests passed \"quoted\"".into(),
        }],
    );
    sandbox.fake("notify-send", "");
    sandbox.fake("osascript", "");
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", free_port().to_string())
        .spawn()
        .unwrap();
    let acks = acks(&from_laptop, 1);
    child.kill().unwrap();
    child.wait().unwrap();

    let shown = if cfg!(target_os = "macos") {
        sandbox.calls("osascript")
    } else {
        sandbox.calls("notify-send")
    };
    assert!(shown.ends_with("tests passed \"quoted\"\n"), "{shown}");
    assert_eq!(acks, [ack(1)]);
}

#[test]
fn a_firefox_laptop_gets_a_proxied_profile_and_the_tab() {
    let sandbox = Sandbox::new("connect-firefox");
    let from_laptop = relay_ssh(
        &sandbox,
        &[Request::Open {
            url: "http://localhost:3000/".into(),
        }],
    );
    sandbox.fake("firefox", "");
    std::fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    sandbox.write(".config/tether/config.toml", "browser = \"firefox\"\n");
    let port = free_port();
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", port.to_string())
        .spawn()
        .unwrap();
    let acks = acks(&from_laptop, 1);
    child.kill().unwrap();
    child.wait().unwrap();

    let profile = sandbox.dir.join(".config/tether/firefox");
    assert_eq!(
        sandbox.calls("firefox"),
        format!(
            "--profile {} --new-tab http://localhost:3000/\n",
            profile.display()
        )
    );
    let prefs = std::fs::read_to_string(profile.join("user.js")).unwrap();
    assert!(
        prefs.contains(&format!(
            r#"user_pref("network.proxy.socks_port", {port});"#
        )),
        "{prefs}"
    );
    assert!(
        prefs.contains(r#"user_pref("network.proxy.allow_hijacking_localhost", true);"#),
        "{prefs}"
    );
    assert_eq!(acks, [ack(1)]);
}

/// Runs `tether status` in the sandbox, with the runtime directory a
/// foreground connect in it uses.
fn status(sandbox: &Sandbox, port: u16) -> std::process::Output {
    sandbox
        .tether(&["status"])
        .env("TETHER_PORT", port.to_string())
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .output()
        .unwrap()
}

fn wait_for(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "timed out");
        thread::sleep(Duration::from_millis(50));
    }
}

/// An ssh that logs in and opens the proxy, as the real one does, until
/// killed. Its pid is written to `ssh.pid`.
fn listening_ssh(sandbox: &Sandbox) {
    listening_ssh_saying(sandbox, "");
}

/// A listening ssh whose relay prints `hello` first.
fn listening_ssh_saying(sandbox: &Sandbox, hello: &str) {
    sandbox.fake(
        "ssh",
        &format!(
            r#"echo '{hello}'
echo $$ > '{}'
port=$(echo "$*" | sed -n 's/.*-D 127.0.0.1:\([0-9]*\).*/\1/p')
exec python3 -c "import socket,time; s=socket.socket(); s.bind(('127.0.0.1', $port)); s.listen(); time.sleep(30)""#,
            sandbox.dir.join("ssh.pid").display()
        ),
    );
}

/// A running `tether connect` and the stand-in ssh it started, both stopped
/// when dropped, so a test that fails part way leaves neither running: a
/// connect left behind would retry with the real ssh once the sandbox is
/// gone.
struct Running<'a> {
    sandbox: &'a Sandbox,
    connect: std::process::Child,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        let _ = self.connect.kill();
        let _ = self.connect.wait();
        if let Ok(ssh) = std::fs::read_to_string(self.sandbox.dir.join("ssh.pid")) {
            let _ = std::process::Command::new("kill").arg(ssh.trim()).status();
        }
    }
}

fn alive(pid: &str) -> bool {
    std::process::Command::new("kill")
        .args(["-0", pid.trim()])
        .status()
        .unwrap()
        .success()
}

#[test]
fn status_on_the_laptop_shows_the_connection() {
    let sandbox = Sandbox::new("connect-status");
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    listening_ssh(&sandbox);
    let port = free_port();

    let out = status(&sandbox, port);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("this machine is not connected to a server"),
        "{}",
        stderr(&out)
    );

    let _connect = Running {
        sandbox: &sandbox,
        connect: sandbox
            .tether(&["connect", "--foreground", "devbox"])
            .env("TETHER_PORT", port.to_string())
            .env_remove("INVOCATION_ID")
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    };
    wait_for(|| status(&sandbox, port).status.success());
    let out = status(&sandbox, port);
    assert!(
        stdout(&out)
            .starts_with("connected to devbox, in a terminal (tether connect --foreground), for "),
        "{}",
        stdout(&out)
    );
}

#[test]
fn status_on_the_laptop_names_a_port_held_by_something_else() {
    let sandbox = Sandbox::new("connect-status-other");
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let out = status(&sandbox, port);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains(&format!("something else holds 127.0.0.1:{port}")),
        "{}",
        stderr(&out)
    );
}

#[test]
fn stopping_connect_stops_its_ssh() {
    let sandbox = Sandbox::new("connect-stops-ssh");
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    listening_ssh(&sandbox);
    let port = free_port();
    let mut running = Running {
        sandbox: &sandbox,
        connect: sandbox
            .tether(&["connect", "--foreground"])
            .env("TETHER_PORT", port.to_string())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    };
    wait_for(|| sandbox.dir.join("ssh.pid").exists());
    let ssh = std::fs::read_to_string(sandbox.dir.join("ssh.pid")).unwrap();
    wait_for(|| TcpListener::bind(("127.0.0.1", port)).is_err());

    // As `kill` or a closed terminal would, without reaching ssh directly.
    std::process::Command::new("kill")
        .arg(running.connect.id().to_string())
        .status()
        .unwrap();
    running.connect.wait().unwrap();
    wait_for(|| !alive(&ssh));
    assert!(
        TcpListener::bind(("127.0.0.1", port)).is_ok(),
        "the proxy port is still held"
    );
}

#[test]
fn connect_answers_benchs_ping_and_reports_its_cpu_time() {
    let sandbox = Sandbox::new("connect-bench");
    let from_laptop = relay_ssh(&sandbox, &[Request::Ping, Request::Usage]);
    let mut child = sandbox
        .tether(&["connect", "--foreground"])
        .env("TETHER_PORT", free_port().to_string())
        .spawn()
        .unwrap();
    let mut acks = acks(&from_laptop, 2);
    child.kill().unwrap();
    child.wait().unwrap();

    // The laptop answers each request on a thread of its own, so the acks
    // can come back in either order.
    acks.sort_by_key(|message| match message {
        Message::Request { id, .. } | Message::Ack { id, .. } => *id,
    });
    assert_eq!(acks[0], ack(1));
    let Message::Ack { id: 2, ack: usage } = &acks[1] else {
        panic!("{acks:?}");
    };
    assert_eq!(usage.error, None, "{usage:?}");
    assert!(usage.laptop_cpu_us.is_some(), "{usage:?}");
}

#[test]
fn with_an_older_tether_on_the_server_the_proxy_stays_and_status_names_the_server() {
    // Its relay never says hello.
    mismatched_server("connect-old-server", "", "devbox");
}

#[test]
fn with_a_newer_tether_on_the_server_the_proxy_stays_and_status_names_the_laptop() {
    mismatched_server(
        "connect-new-server",
        r#"{"type":"hello","version":4}"#,
        "this laptop",
    );
}

/// Connects to a server whose relay says `hello`, which this tether cannot
/// talk to, and checks the proxy stays up while `status` names `upgrade` as
/// the side to upgrade.
fn mismatched_server(test: &str, hello: &str, upgrade: &str) {
    let sandbox = Sandbox::new(test);
    std::fs::create_dir_all(sandbox.dir.join("run")).unwrap();
    listening_ssh_saying(&sandbox, hello);
    let port = free_port();
    let _connect = Running {
        sandbox: &sandbox,
        connect: sandbox
            .tether(&["connect", "--foreground", "devbox"])
            .env("TETHER_PORT", port.to_string())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    };
    // Given up on a few seconds after the proxy comes up.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut out = status(&sandbox, port);
    while !stdout(&out).contains("upgrade") && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(100));
        out = status(&sandbox, port);
    }
    let proxy_up = std::net::TcpStream::connect(("127.0.0.1", port)).is_ok();

    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let lines: Vec<&str> = report.lines().collect();
    assert!(lines[0].starts_with("connected to devbox,"), "{report}");
    assert!(
        lines
            .get(1)
            .is_some_and(|line| line.ends_with(&format!("upgrade tether on {upgrade}"))),
        "{report}"
    );
    assert!(proxy_up, "the proxy is down");
    assert_eq!(sandbox.calls("ssh").lines().count(), 1, "it reconnected");
}
