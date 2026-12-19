//! Screenshots end to end, with no desktop: a real `tether connect` watching
//! a folder in the sandbox, joined through stand-in ssh to the real relay
//! and hub, as a laptop and the server are. Both share the sandbox as HOME,
//! so the laptop's `~/Pictures/Screenshots` and the server's
//! `~/Screenshots` are side by side in it.

#![cfg(target_os = "linux")]

mod common;

use std::ffi::CString;
use std::fs;
use std::io::Write;
use std::os::fd::FromRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use common::{
    Connect, Sandbox, paste_on_server, png, server, servers_laptops, start_connect, stderr, stdout,
};

/// The laptop's screenshot folder when nothing is configured: Spectacle's.
fn pictures(sandbox: &Sandbox) -> PathBuf {
    sandbox.dir.join("Pictures/Screenshots")
}

/// The server's.
fn saved(sandbox: &Sandbox) -> PathBuf {
    sandbox.dir.join("Screenshots")
}

/// Starts `tether connect` with a runtime directory of its own, and waits
/// until it is linked to the server and watching its screenshot folder.
fn laptop(sandbox: &Sandbox) -> (Connect, PathBuf) {
    let runtime = sandbox.dir.join("laptop");
    fs::create_dir_all(&runtime).unwrap();
    let connect = start_connect(sandbox, &runtime, None);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(connect.log().contains("sending screenshots saved in") && servers_laptops(sandbox) == 1)
    {
        assert!(
            Instant::now() < deadline,
            "not linked and watching: {}",
            connect.log()
        );
        thread::sleep(Duration::from_millis(20));
    }
    (connect, runtime)
}

/// Waits for the server's `latest.png` to be `bytes`, and returns how long
/// that took and the file it names.
fn wait_for_latest(sandbox: &Sandbox, bytes: &[u8], since: Instant) -> (Duration, PathBuf) {
    let latest = saved(sandbox).join("latest.png");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if fs::read(&latest).is_ok_and(|now| now == bytes) {
            let took = since.elapsed();
            return (took, saved(sandbox).join(fs::read_link(&latest).unwrap()));
        }
        assert!(Instant::now() < deadline, "latest.png never became it");
        thread::sleep(Duration::from_millis(5));
    }
}

/// Whether the server's folder stays without a screenshot for a while, for
/// a check that one is not sent.
fn stays_empty(sandbox: &Sandbox) -> bool {
    thread::sleep(Duration::from_millis(500));
    !saved(sandbox).join("latest.png").exists()
}

fn hostname() -> String {
    fs::read_to_string("/proc/sys/kernel/hostname")
        .unwrap()
        .trim()
        .to_owned()
}

#[test]
fn a_screenshot_is_on_the_server_as_latest_within_a_second_and_pastes_there() {
    let sandbox = server("screenshot");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    let shot = png(300 * 1024);
    let taken = Instant::now();
    fs::write(
        pictures(&sandbox).join("Screenshot_20261211_140327.png"),
        &shot,
    )
    .unwrap();
    let (took, file) = wait_for_latest(&sandbox, &shot, taken);
    eprintln!("on the server in {took:?}");
    assert!(took < Duration::from_secs(1), "took {took:?}");

    let name = file.file_name().unwrap().to_string_lossy().into_owned();
    assert!(
        name.ends_with(&format!("-{}.png", hostname())),
        "saved as {name}"
    );
    assert_eq!(
        name.len(),
        "2026-12-11_14-03-27-".len() + hostname().len() + 4
    );
    // Ctrl+V in Claude Code on the server pastes it.
    let deadline = Instant::now() + Duration::from_secs(5);
    while paste_on_server(&sandbox, "image/png").as_deref() != Some(&shot[..]) {
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_screenshot_still_being_written_is_sent_only_once_closed() {
    let sandbox = server("screenshot-half");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    let shot = png(300 * 1024);
    let mut file = fs::File::create(pictures(&sandbox).join("shot.png")).unwrap();
    file.write_all(&shot[..shot.len() / 2]).unwrap();
    file.flush().unwrap();
    assert!(stays_empty(&sandbox), "sent half: {}", on_laptop.log());
    assert_eq!(on_laptop.sent("Screenshot"), 0, "{}", on_laptop.log());

    file.write_all(&shot[shot.len() / 2..]).unwrap();
    let closed = Instant::now();
    drop(file);
    wait_for_latest(&sandbox, &shot, closed);
}

/// How many screenshots the server has saved, `latest` aside.
fn saved_count(sandbox: &Sandbox) -> usize {
    fs::read_dir(saved(sandbox)).map_or(0, |entries| {
        entries
            .flatten()
            .filter(|entry| !entry.file_name().to_string_lossy().starts_with("latest."))
            .count()
    })
}

fn c_path(path: &Path) -> CString {
    CString::new(path.as_os_str().as_bytes()).unwrap()
}

/// Saves `bytes` as `dir/name` as Qt's QSaveFile does on Linux, and so
/// Spectacle: written to a file with no name, made with O_TMPFILE, then
/// linked into place whole and closed. inotify names each close of it
/// `#<inode>`, never `name`, and for Qt's reports one before the link as
/// well as one after: made here by a second descriptor closed first.
fn save_as_qt_does(dir: &Path, name: &str, bytes: &[u8]) {
    // SAFETY: the path is NUL-terminated and outlives the call.
    let fd = unsafe {
        libc::open(
            c_path(dir).as_ptr(),
            libc::O_TMPFILE | libc::O_WRONLY,
            0o644,
        )
    };
    assert!(fd >= 0, "O_TMPFILE: {}", std::io::Error::last_os_error());
    // SAFETY: fd was just opened and is owned by nothing else.
    let mut file = unsafe { fs::File::from_raw_fd(fd) };
    file.write_all(bytes).unwrap();
    let unnamed = format!("/proc/self/fd/{fd}");
    drop(fs::File::options().write(true).open(&unnamed).unwrap());
    // inotify folds an event into the same one still unread before it, so
    // a moment for tether to read the first, as it may Qt's.
    thread::sleep(Duration::from_millis(50));
    let unnamed = c_path(Path::new(&unnamed));
    // SAFETY: both paths are NUL-terminated and outlive the call.
    let linked = unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            unnamed.as_ptr(),
            libc::AT_FDCWD,
            c_path(&dir.join(name)).as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    };
    assert_eq!(linked, 0, "linkat: {}", std::io::Error::last_os_error());
    drop(file);
}

#[test]
fn a_screenshot_spectacle_saves_through_an_unnamed_file_is_on_the_server_once() {
    let sandbox = server("screenshot-tmpfile");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    let shot = png(300 * 1024);
    let taken = Instant::now();
    save_as_qt_does(&pictures(&sandbox), "Screenshot_20261211_140327.png", &shot);
    let (took, _) = wait_for_latest(&sandbox, &shot, taken);
    assert!(took < Duration::from_secs(1), "took {took:?}");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(saved_count(&sandbox), 1, "{}", on_laptop.log());
}

#[test]
fn a_screenshot_written_aside_and_renamed_into_place_is_saved_once() {
    let sandbox = server("screenshot-renamed");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    // As QSaveFile does where O_TMPFILE is not to be had, and other tools:
    // written whole under a name of its own, then renamed. Renamed at once,
    // the name it was written under is gone when tether looks, so it is the
    // rename that sends it.
    let quick = png(300 * 1024);
    let aside = pictures(&sandbox).join("Screenshot.png.AbCdEf");
    fs::write(&aside, &quick).unwrap();
    fs::rename(&aside, pictures(&sandbox).join("Screenshot.png")).unwrap();
    wait_for_latest(&sandbox, &quick, Instant::now());

    // Renamed only once it was sent under the name it was written under, as
    // a slow writer's may be, it is the same file, so it is not sent again.
    let slow = png(200 * 1024);
    let aside = pictures(&sandbox).join("Screenshot-1.png.GhIjKl");
    fs::write(&aside, &slow).unwrap();
    wait_for_latest(&sandbox, &slow, Instant::now());
    fs::rename(&aside, pictures(&sandbox).join("Screenshot-1.png")).unwrap();
    thread::sleep(Duration::from_millis(500));
    assert_eq!(saved_count(&sandbox), 2, "{}", on_laptop.log());
}

#[test]
fn a_named_pipe_in_the_folder_does_not_stop_screenshots() {
    let sandbox = server("screenshot-fifo");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    let pipe = pictures(&sandbox).join("pipe.png");
    // SAFETY: the path is NUL-terminated and outlives the call.
    assert_eq!(unsafe { libc::mkfifo(c_path(&pipe).as_ptr(), 0o600) }, 0);
    // Opened for writing and closed, as inotify reports a written file;
    // read and write, so the open does not wait for a reader.
    drop(
        fs::File::options()
            .read(true)
            .write(true)
            .open(&pipe)
            .unwrap(),
    );

    let shot = png(1024);
    fs::write(pictures(&sandbox).join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
    assert_eq!(saved_count(&sandbox), 1, "{}", on_laptop.log());
}

#[test]
fn a_file_that_is_not_an_image_is_not_sent() {
    let sandbox = server("screenshot-not-image");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    fs::write(pictures(&sandbox).join("notes.txt"), "not a screenshot").unwrap();
    fs::write(
        pictures(&sandbox).join("fake.png"),
        "named as one, but text",
    )
    .unwrap();
    assert!(stays_empty(&sandbox), "{}", on_laptop.log());
    assert!(!saved(&sandbox).exists(), "{}", on_laptop.log());
    assert_eq!(on_laptop.sent("Screenshot"), 0, "{}", on_laptop.log());

    // The watcher is still there for a real one.
    let shot = png(1024);
    fs::write(pictures(&sandbox).join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
}

#[test]
fn a_screenshot_over_64_mib_is_not_sent_and_the_log_says_so() {
    let sandbox = server("screenshot-large");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    fs::write(pictures(&sandbox).join("huge.png"), png(64 << 20)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !on_laptop.log().contains("too large to share") {
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(on_laptop.sent("Image"), 0, "{}", on_laptop.log());
    assert!(!saved(&sandbox).exists(), "{}", on_laptop.log());
}

/// Sets when `path` was last written to `age` ago.
fn age(path: &Path, age: Duration) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - age)
        .unwrap();
}

#[test]
fn screenshots_over_30_days_old_go_when_a_new_one_arrives_and_nothing_else_does() {
    let sandbox = server("screenshot-prune");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    fs::create_dir_all(saved(&sandbox)).unwrap();
    let day = Duration::from_secs(24 * 60 * 60);
    let old = saved(&sandbox).join("2026-11-10_09-00-00-desktop.png");
    let recent = saved(&sandbox).join("2026-12-10_09-00-00-desktop.png");
    let mine = saved(&sandbox).join("diagram.png");
    for (path, days) in [(&old, 31), (&recent, 29), (&mine, 31)] {
        fs::write(path, png(10)).unwrap();
        age(path, day * days);
    }
    let (_on_laptop, _runtime) = laptop(&sandbox);

    let shot = png(1024);
    fs::write(pictures(&sandbox).join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
    assert!(!old.exists(), "the 31-day-old screenshot was kept");
    assert!(recent.exists(), "a 29-day-old screenshot was removed");
    assert!(mine.exists(), "a file tether did not save was removed");
}

#[test]
fn the_same_image_saved_twice_crosses_once() {
    let sandbox = server("screenshot-twice");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _runtime) = laptop(&sandbox);

    let shot = png(300 * 1024);
    fs::write(pictures(&sandbox).join("one.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
    fs::write(pictures(&sandbox).join("two.png"), &shot).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while on_laptop.sent("Screenshot") < 3 {
        // Once missing, once with its bytes there, then the second.
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(20));
    }
    assert!(on_laptop.sends_no_more("Image", 1), "{}", on_laptop.log());
    assert!(
        on_laptop.sends_no_more("Clipboard", 1),
        "{}",
        on_laptop.log()
    );
    // Saved again all the same, as the screenshot it is.
    let deadline = Instant::now() + Duration::from_secs(5);
    while saved_count(&sandbox) != 2 {
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_folder_made_after_connect_starts_is_watched_as_configured() {
    let sandbox = server("screenshot-later");
    fs::create_dir_all(sandbox.dir.join(".config/tether")).unwrap();
    sandbox.write(
        ".config/tether/config.toml",
        "screenshots = \"~/Shots/taken\"\n",
    );
    let runtime = sandbox.dir.join("laptop");
    fs::create_dir_all(&runtime).unwrap();
    let on_laptop = start_connect(&sandbox, &runtime, None);
    let deadline = Instant::now() + Duration::from_secs(10);
    while servers_laptops(&sandbox) != 1 {
        assert!(Instant::now() < deadline, "{}", on_laptop.log());
        thread::sleep(Duration::from_millis(20));
    }

    let folder = sandbox.dir.join("Shots/taken");
    fs::create_dir_all(&folder).unwrap();
    let deadline = Instant::now() + Duration::from_millis(500);
    while !on_laptop.log().contains("sending screenshots saved in") {
        assert!(
            Instant::now() < deadline,
            "the folder was not noticed: {}",
            on_laptop.log()
        );
        thread::sleep(Duration::from_millis(10));
    }
    let shot = png(1024);
    fs::write(folder.join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
}

#[test]
fn a_screenshot_folder_deleted_and_made_again_is_watched_again() {
    let sandbox = server("screenshot-remade");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, _) = laptop(&sandbox);
    let watching = || {
        on_laptop
            .log()
            .matches("sending screenshots saved in")
            .count()
    };
    assert_eq!(watching(), 1, "{}", on_laptop.log());

    // As when the folder is cleared out and Spectacle makes it again.
    fs::remove_dir_all(pictures(&sandbox)).unwrap();
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while watching() < 2 {
        assert!(
            Instant::now() < deadline,
            "the folder made again was not watched: {}",
            on_laptop.log()
        );
        thread::sleep(Duration::from_millis(10));
    }
    let shot = png(1024);
    fs::write(pictures(&sandbox).join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
}

#[test]
fn while_the_clipboard_is_paused_a_screenshot_is_saved_but_not_pasted() {
    let sandbox = server("screenshot-paused");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (on_laptop, runtime) = laptop(&sandbox);
    let out = sandbox
        .tether(&["clipboard", "pause"])
        .env("XDG_RUNTIME_DIR", &runtime)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));

    let shot = png(1024);
    fs::write(pictures(&sandbox).join("shot.png"), &shot).unwrap();
    wait_for_latest(&sandbox, &shot, Instant::now());
    assert!(
        on_laptop.sends_no_more("Clipboard", 0),
        "{}",
        on_laptop.log()
    );
    assert_eq!(paste_on_server(&sandbox, "image/png"), None);
}

#[test]
fn bench_times_a_1_mb_screenshot_from_the_laptop() {
    let sandbox = server("screenshot-bench");
    fs::create_dir_all(pictures(&sandbox)).unwrap();
    let (_on_laptop, _runtime) = laptop(&sandbox);
    let out = sandbox
        .tether(&["bench", "--window", "1"])
        .env("XDG_RUNTIME_DIR", sandbox.dir.join("run"))
        .output()
        .unwrap();
    let report = stdout(&out);
    eprintln!("{report}");
    let line = report
        .lines()
        .find(|line| line.starts_with("screenshot"))
        .unwrap_or_default();
    assert!(line.starts_with("screenshot    1 MB in "), "{report}");
    // Whether it is within budget says little of a debug build sharing the
    // machine with every other test; that it was timed, whole, says the
    // laptop and the hub both took part.
    assert!(line.contains("budget 1000.0 ms"), "{report}");
}
