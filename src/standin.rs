//! Stand-ins for `wl-paste`, `wl-copy` and `xclip` on the server, which has
//! no display and so no clipboard of its own: a program there that pastes or
//! copies through them, as Claude Code pastes an image on Ctrl+V, uses the
//! shared clipboard the hub holds.
//!
//! tether answers to each of those names: run through a link named
//! `wl-paste`, it is the stand-in for `wl-paste`. The relay makes the links,
//! next to tether, when the first laptop connects ([`install`]), so they come
//! with tether to the server and nowhere else.
//!
//! When the display the tool would use is live, as on a desktop, the stand-in
//! hands over to the real tool of the same name, the next on PATH, so it
//! never takes the place of a real clipboard.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::link::MAX_MESSAGE;
use crate::{config, hub};

/// What a stand-in asks the hub, as the first line on its socket.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Board {
    /// The types the held item can be pasted as.
    Types,
    /// The held item as `mime`; with `None`, its text, else its image.
    Paste { mime: Option<String> },
    /// `size` bytes, which follow the line, copied as `mime`; with `None`,
    /// as text.
    Copy { mime: Option<String>, size: u64 },
}

/// The hub's answer, one line, followed by `size` bytes.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Answer {
    /// `None` when it worked, else a one-line reason.
    pub error: Option<String>,
    /// The types the held item can be pasted as, or for a paste, the one
    /// it was pasted as.
    pub types: Vec<String>,
    pub size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tool {
    WlPaste,
    WlCopy,
    Xclip,
}

const TOOLS: [Tool; 3] = [Tool::WlPaste, Tool::WlCopy, Tool::Xclip];

impl Tool {
    fn name(self) -> &'static str {
        match self {
            Tool::WlPaste => "wl-paste",
            Tool::WlCopy => "wl-copy",
            Tool::Xclip => "xclip",
        }
    }
}

/// The tool this process was started as, if a stand-in's.
pub fn called_as() -> Option<Tool> {
    let arg0 = std::env::args_os().next()?;
    let name = Path::new(&arg0).file_name()?;
    TOOLS.into_iter().find(|tool| name == tool.name())
}

/// Runs the stand-in for `tool`, or the real tool when there is a display.
pub fn run(tool: Tool) -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let result = match live_display(tool, &args) {
        Some(display) => Err(hand_over(tool, &display, &args)),
        None => parse(tool, &args).and_then(act),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{}: {err:#}", tool.name());
            ExitCode::FAILURE
        }
    }
}

/// The display `tool` would use, when one is live: `WAYLAND_DISPLAY` for
/// wl-clipboard, and `DISPLAY` or `-display` for xclip.
fn live_display(tool: Tool, args: &[OsString]) -> Option<String> {
    match tool {
        Tool::WlPaste | Tool::WlCopy => {
            let display = std::env::var("WAYLAND_DISPLAY")
                .ok()
                .filter(|d| !d.is_empty())?;
            let path = match Path::new(&display) {
                path if path.is_absolute() => path.to_path_buf(),
                _ => config::runtime_dir().ok()?.join(&display),
            };
            UnixStream::connect(&path)
                .is_ok()
                .then(|| format!("WAYLAND_DISPLAY={display}"))
        }
        Tool::Xclip => {
            let named = args
                .iter()
                .position(|arg| matches!(xclip_option(arg), Some("display")))
                .and_then(|at| args.get(at + 1))
                .map(|display| display.to_string_lossy().into_owned());
            let display = named
                .or_else(|| std::env::var("DISPLAY").ok())
                .filter(|d| !d.is_empty())?;
            x_live(&display).then(|| format!("DISPLAY={display}"))
        }
    }
}

/// Whether an X server answers at `display`, `[host]:number[.screen]`: on
/// its socket in /tmp/.X11-unix when local, else on TCP port 6000 + number,
/// as ssh's X forwarding listens.
fn x_live(display: &str) -> bool {
    let Some((host, rest)) = display.rsplit_once(':') else {
        return false;
    };
    let Ok(number) = rest.split('.').next().unwrap_or_default().parse::<u16>() else {
        return false;
    };
    let host = host.strip_prefix("unix/").unwrap_or(host);
    if host.is_empty() || host == "unix" {
        return UnixStream::connect(format!("/tmp/.X11-unix/X{number}")).is_ok();
    }
    let Some(port) = number.checked_add(6000) else {
        return false;
    };
    (host, port)
        .to_socket_addrs()
        .ok()
        .and_then(|mut addrs| addrs.next())
        .is_some_and(|addr| TcpStream::connect_timeout(&addr, Duration::from_secs(1)).is_ok())
}

/// Runs the real `tool`, the first on PATH that is not tether, in this
/// process's place, so its exit status is the caller's; returns only if it
/// cannot.
fn hand_over(tool: Tool, display: &str, args: &[OsString]) -> anyhow::Error {
    let me = std::env::current_exe().and_then(fs::canonicalize).ok();
    let me = me.as_deref().and_then(Path::file_name);
    let real = on_path(tool).find(|candidate| {
        // Any tether's stand-in is skipped, not only this one's, so two
        // tethers on PATH never hand over to each other without end.
        let canonical = fs::canonicalize(candidate).ok();
        canonical.as_deref().and_then(Path::file_name) != me
    });
    match real {
        Some(real) => {
            let err = Command::new(&real).arg0(tool.name()).args(args).exec();
            anyhow!("could not run {}: {err}", real.display())
        }
        None => anyhow!(
            "{display} is live, but no {} other than tether's stand-in is on PATH",
            tool.name()
        ),
    }
}

/// Every executable file named for `tool` on PATH, in the order a shell
/// would find them.
fn on_path(tool: Tool) -> impl Iterator<Item = PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .map(move |dir| dir.join(tool.name()))
        .filter(|candidate| {
            fs::metadata(candidate)
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
        .collect::<Vec<_>>()
        .into_iter()
}

/// What a stand-in was asked to do.
#[derive(Debug, PartialEq, Eq)]
enum Action {
    /// List the types the clipboard holds; for xclip, after `TARGETS`, as
    /// an X clipboard lists itself.
    Types { targets: bool },
    /// Write the clipboard as `mime` to stdout, adding a newline after text
    /// with `newline`, as wl-paste does even when it ends in one, or
    /// dropping its last newline with `trim`.
    Paste {
        mime: Option<String>,
        newline: bool,
        trim: bool,
    },
    /// Copy `text`, else the named files joined, else stdin, as `mime`,
    /// dropping the last newline with `trim`, and with `echo` writing it to
    /// stdout too, as `xclip -filter` does.
    Copy {
        mime: Option<String>,
        text: Option<String>,
        files: Vec<PathBuf>,
        trim: bool,
        echo: bool,
    },
    /// Say what this is.
    About,
}

/// Why a selection other than the clipboard is refused.
const ONLY_CLIPBOARD: &str =
    "tether shares only the clipboard, not the primary selection; use the clipboard";

fn parse(tool: Tool, args: &[OsString]) -> Result<Action> {
    match tool {
        Tool::WlPaste => parse_wl_paste(args),
        Tool::WlCopy => parse_wl_copy(args),
        Tool::Xclip => parse_xclip(args),
    }
}

/// An option's value: the rest of `--name=value`, else the next argument.
fn value(arg: &str, rest: &mut impl Iterator<Item = String>) -> Result<String> {
    if let Some((_, value)) = arg.split_once('=') {
        return Ok(value.to_owned());
    }
    rest.next().with_context(|| format!("{arg} needs a value"))
}

fn strings(args: &[OsString]) -> impl Iterator<Item = String> {
    args.iter().map(|arg| arg.to_string_lossy().into_owned())
}

fn parse_wl_paste(args: &[OsString]) -> Result<Action> {
    let (mut list, mut mime, mut newline) = (false, None, true);
    let mut args = strings(args);
    while let Some(arg) = args.next() {
        match arg.split('=').next().unwrap_or_default() {
            "-l" | "--list-types" => list = true,
            "-n" | "--no-newline" => newline = false,
            "-t" | "--type" => mime = Some(value(&arg, &mut args)?),
            "-s" | "--seat" => drop(value(&arg, &mut args)?),
            "-p" | "--primary" => bail!(ONLY_CLIPBOARD),
            "-w" | "--watch" => bail!("tether's stand-in cannot watch the clipboard"),
            "-h" | "--help" | "-v" | "--version" => return Ok(Action::About),
            _ => bail!("unknown option {arg}"),
        }
    }
    Ok(if list {
        Action::Types { targets: false }
    } else {
        Action::Paste {
            mime,
            newline,
            trim: false,
        }
    })
}

fn parse_wl_copy(args: &[OsString]) -> Result<Action> {
    let (mut mime, mut trim, mut words) = (None, false, Vec::new());
    let mut args = strings(args);
    while let Some(arg) = args.next() {
        match arg.split('=').next().unwrap_or_default() {
            "--" => words.extend(args.by_ref()),
            "-t" | "--type" => mime = Some(value(&arg, &mut args)?),
            "-n" | "--trim-newline" => trim = true,
            // The hub holds the copy, so there is nothing to stay for.
            "-f" | "--foreground" | "-o" | "--paste-once" => {}
            "-s" | "--seat" => drop(value(&arg, &mut args)?),
            "-p" | "--primary" => bail!(ONLY_CLIPBOARD),
            "-c" | "--clear" => bail!("tether's stand-in cannot clear the shared clipboard"),
            "-h" | "--help" | "-v" | "--version" => return Ok(Action::About),
            option if option.starts_with('-') && option.len() > 1 => {
                bail!("unknown option {arg}")
            }
            _ => words.push(arg),
        }
    }
    Ok(Action::Copy {
        mime,
        text: (!words.is_empty()).then(|| words.join(" ")),
        files: Vec::new(),
        trim,
        echo: false,
    })
}

/// xclip's options, and how short a prefix of each it takes, so `-o`,
/// `-sel` and `-selection` all work as they do with xclip.
const XCLIP_OPTIONS: [(&str, usize); 16] = [
    ("in", 1),
    ("out", 1),
    ("selection", 2),
    ("target", 1),
    ("display", 1),
    ("filter", 1),
    ("rmlastnl", 1),
    ("loops", 1),
    ("wait", 1),
    ("noutf8", 2),
    ("quiet", 1),
    ("silent", 2),
    ("sensitive", 3),
    ("verbose", 2),
    ("version", 4),
    ("help", 1),
];

/// The xclip option `arg` names, if any.
fn xclip_option(arg: &OsStr) -> Option<&'static str> {
    let name = arg.to_str()?.strip_prefix('-')?;
    let name = name.strip_prefix('-').unwrap_or(name);
    XCLIP_OPTIONS
        .iter()
        .find(|(option, shortest)| name.len() >= *shortest && option.starts_with(name))
        .map(|(option, _)| *option)
}

fn parse_xclip(args: &[OsString]) -> Result<Action> {
    let (mut out, mut mime, mut trim, mut echo) = (false, None, false, false);
    // xclip's own default is the primary selection, which tether does not
    // share, so a call that names none is refused rather than surprising.
    let mut clipboard = false;
    let mut files = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut next = || {
            args.next()
                .map(|value| value.to_string_lossy().into_owned())
                .with_context(|| format!("{} needs a value", arg.to_string_lossy()))
        };
        match xclip_option(arg) {
            Some("in") => out = false,
            Some("out") => out = true,
            Some("selection") => {
                let selection = next()?;
                if selection.is_empty() || !"clipboard".starts_with(selection.as_str()) {
                    bail!(ONLY_CLIPBOARD);
                }
                clipboard = true;
            }
            Some("target") => mime = Some(next()?),
            Some("display" | "loops" | "wait") => drop(next()?),
            Some("filter") => echo = true,
            Some("rmlastnl") => trim = true,
            Some("version" | "help") => return Ok(Action::About),
            Some(_) => {}
            None if arg.to_str().is_some_and(|arg| arg.starts_with('-')) => {
                bail!("unknown option {}", arg.to_string_lossy())
            }
            None => files.push(PathBuf::from(arg)),
        }
    }
    if !clipboard {
        bail!(ONLY_CLIPBOARD);
    }
    Ok(match (out, mime) {
        (true, Some(mime)) if mime == "TARGETS" => Action::Types { targets: true },
        (true, mime) => Action::Paste {
            mime,
            newline: false,
            trim,
        },
        (false, mime) => Action::Copy {
            mime,
            text: None,
            files,
            trim,
            echo,
        },
    })
}

fn act(action: Action) -> Result<()> {
    let mut stdout = io::stdout().lock();
    match action {
        Action::About => {
            println!(
                "tether {}'s stand-in, answered from the shared clipboard",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Action::Types { targets } => {
            let (answer, _) = ask(&Board::Types, &[])?;
            if targets {
                writeln!(stdout, "TARGETS")?;
            }
            for mime in answer.types {
                writeln!(stdout, "{mime}")?;
            }
            Ok(())
        }
        Action::Paste {
            mime,
            newline,
            trim,
        } => {
            let (answer, mut bytes) = ask(&Board::Paste { mime }, &[])?;
            // By the type the hub pasted, as asked for none, an image comes
            // as it is.
            let text = answer
                .types
                .first()
                .is_none_or(|served| crate::clipboard::is_text(served));
            if text && trim && bytes.last() == Some(&b'\n') {
                bytes.pop();
            }
            if text && newline {
                bytes.push(b'\n');
            }
            stdout.write_all(&bytes)?;
            Ok(stdout.flush()?)
        }
        Action::Copy {
            mime,
            text,
            files,
            trim,
            echo,
        } => {
            let mut bytes = match text {
                Some(text) => text.into_bytes(),
                None => read_input(&files)?,
            };
            if trim && bytes.last() == Some(&b'\n') {
                bytes.pop();
            }
            if echo {
                stdout.write_all(&bytes)?;
                stdout.flush()?;
            }
            // Images copied without a type are told by their first bytes,
            // as wl-copy does.
            let mime = mime.or_else(|| sniff(&bytes).map(str::to_owned));
            let size = bytes.len() as u64;
            ask(&Board::Copy { mime, size }, &bytes).map(drop)
        }
    }
}

/// The files named, one after another, else stdin, up to what the link
/// carries.
fn read_input(files: &[PathBuf]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let limit = MAX_MESSAGE as u64 + 1;
    if files.is_empty() {
        io::stdin().take(limit).read_to_end(&mut bytes)?;
    }
    for file in files {
        let left = limit - bytes.len() as u64;
        fs::File::open(file)
            .with_context(|| format!("could not read {}", file.display()))?
            .take(left)
            .read_to_end(&mut bytes)?;
    }
    if bytes.len() > MAX_MESSAGE {
        bail!("only copies up to {} MiB are shared", MAX_MESSAGE >> 20);
    }
    Ok(bytes)
}

/// The image type `bytes` start as, if one.
fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF8") {
        Some("image/gif")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

/// Asks the hub, sending `bytes` after the request: its answer, and the
/// bytes that follow it.
fn ask(board: &Board, bytes: &[u8]) -> Result<(Answer, Vec<u8>)> {
    let path = hub::socket_path()?;
    let stream = hub::connect(&path)?.context("no machine is connected to tether")?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    // A hub that refuses a copy answers before reading it, so a failed
    // write still leaves its answer to read.
    let _ = writeln!(&stream, "{}", serde_json::to_string(board)?)
        .and_then(|()| (&stream).write_all(bytes));
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .context("tether's hub did not answer")?;
    let answer: Answer =
        serde_json::from_str(&line).context("tether's hub's answer was not understood")?;
    if let Some(reason) = answer.error {
        bail!("{reason}");
    }
    let mut bytes = Vec::new();
    reader.take(answer.size).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != answer.size {
        bail!("tether's hub sent only part of the clipboard");
    }
    Ok((answer, bytes))
}

/// Links each stand-in's name to tether, in the directory tether is
/// installed in, so a program on the server that runs `wl-paste` or `xclip`
/// gets the shared clipboard. Only where that directory is on PATH, as
/// `~/.local/bin` is, so links that could not be found are not left about,
/// and never in place of a file already there, such as a real tool. Called
/// by the relay, which runs only on a server; a failure costs only the
/// stand-ins, so it is said and not fatal.
pub fn install() {
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let (Some(dir), Some(name)) = (exe.parent(), exe.file_name()) else {
        return;
    };
    let path = std::env::var_os("PATH").unwrap_or_default();
    let canonical = fs::canonicalize(dir).ok();
    if !std::env::split_paths(&path).any(|entry| fs::canonicalize(entry).ok() == canonical) {
        return;
    }
    let mut made = Vec::new();
    for tool in TOOLS {
        let link = dir.join(tool.name());
        if fs::symlink_metadata(&link).is_ok() {
            continue;
        }
        // By the name alone, so the link follows tether when an upgrade
        // replaces it.
        match std::os::unix::fs::symlink(name, &link) {
            Ok(()) => made.push(tool.name()),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => {
                eprintln!(
                    "tether relay: could not add the {} stand-in to {}: {err}",
                    tool.name(),
                    dir.display()
                );
                return;
            }
        }
    }
    if !made.is_empty() {
        eprintln!(
            "tether relay: {} on this server now use the shared clipboard, through links to tether in {}",
            made.join(", "),
            dir.display()
        );
    }
}

/// The line `tether status` prints on the server: where the stand-ins are,
/// or why a program there that runs `wl-paste` or `xclip` does not reach
/// them. Worked out afresh from the filesystem and this PATH, which is the
/// shell's, as the programs that paste see it, since [`install`] only says
/// what it did on the relay's stderr, which ends in the laptop's log.
pub fn status() -> String {
    match located() {
        Ok(dir) => format!(
            "clipboard on this server: wl-paste, wl-copy and xclip are tether's, in {}",
            dir.display()
        ),
        Err(why) => format!("clipboard on this server: {why}"),
    }
}

/// The directory the stand-ins are found in, or why they are not.
fn located() -> Result<PathBuf, String> {
    let exe = std::env::current_exe()
        .and_then(fs::canonicalize)
        .map_err(|err| format!("cannot find tether's own binary: {err}"))?;
    let dir = exe.parent().ok_or("tether's binary is in no directory")?;
    let is_tether = |path: &Path| fs::canonicalize(path).is_ok_and(|path| path == exe);
    let path = std::env::var_os("PATH").unwrap_or_default();
    let dir_on_path = std::env::split_paths(&path)
        .any(|entry| fs::canonicalize(entry).is_ok_and(|entry| entry == dir));

    let unlinked: Vec<Tool> = TOOLS
        .into_iter()
        .filter(|tool| !is_tether(&dir.join(tool.name())))
        .collect();
    if !unlinked.is_empty() {
        let names = unlinked.iter().map(|tool| tool.name()).collect::<Vec<_>>();
        let taken = unlinked
            .iter()
            .map(|tool| dir.join(tool.name()))
            .find(|link| fs::symlink_metadata(link).is_ok());
        let why = if !dir_on_path {
            format!("{} is not on PATH", dir.display())
        } else if let Some(taken) = taken {
            format!("{} is another program", taken.display())
        } else if !writable(dir) {
            format!("{} is not writable", dir.display())
        } else {
            format!(
                "tether relay links them in {} when that is on its PATH",
                dir.display()
            )
        };
        return Err(format!("no stand-in for {}: {why}", names.join(", ")));
    }
    if !dir_on_path {
        return Err(format!(
            "the stand-ins in {} are unused, as it is not on PATH",
            dir.display()
        ));
    }
    for tool in TOOLS {
        if let Some(first) = on_path(tool).next()
            && !is_tether(&first)
        {
            return Err(format!(
                "{} comes before tether's {} on PATH",
                first.display(),
                tool.name()
            ));
        }
    }
    Ok(dir.to_path_buf())
}

/// Whether this user may add a file to `dir`.
fn writable(dir: &Path) -> bool {
    let Ok(dir) = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()) else {
        return false;
    };
    // SAFETY: access only reads the NUL-terminated path it is given.
    unsafe { libc::access(dir.as_ptr(), libc::W_OK) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<OsString> {
        line.split_whitespace().map(OsString::from).collect()
    }

    #[test]
    fn claude_codes_xclip_calls_list_the_targets_and_paste_the_image() {
        assert_eq!(
            parse_xclip(&args("-selection clipboard -o -t TARGETS")).unwrap(),
            Action::Types { targets: true }
        );
        assert_eq!(
            parse_xclip(&args("-selection clipboard -o -t image/png")).unwrap(),
            Action::Paste {
                mime: Some("image/png".into()),
                newline: false,
                trim: false
            }
        );
        // The same by xclip's shorter and longer spellings.
        assert_eq!(
            parse_xclip(&args("-sel c -out -target image/png")).unwrap(),
            parse_xclip(&args("-selection clipboard -o -t image/png")).unwrap()
        );
    }

    #[test]
    fn xclip_copies_by_default_and_refuses_the_primary_selection() {
        assert!(matches!(
            parse_xclip(&args("-selection clipboard")).unwrap(),
            Action::Copy { mime: None, .. }
        ));
        assert!(matches!(
            parse_xclip(&args("-sel clip -i -t image/png")).unwrap(),
            Action::Copy { mime: Some(mime), .. } if mime == "image/png"
        ));
        for primary in ["-o", "-selection primary -o", "-i"] {
            let err = parse_xclip(&args(primary)).unwrap_err().to_string();
            assert!(err.contains("primary"), "{primary}: {err}");
        }
    }

    #[test]
    fn wl_paste_lists_types_and_pastes_by_type() {
        assert_eq!(
            parse_wl_paste(&args("--list-types")).unwrap(),
            Action::Types { targets: false }
        );
        for line in ["--type image/png", "-t image/png", "--type=image/png"] {
            assert_eq!(
                parse_wl_paste(&args(line)).unwrap(),
                Action::Paste {
                    mime: Some("image/png".into()),
                    newline: true,
                    trim: false
                },
                "{line}"
            );
        }
        let watch = parse_wl_paste(&args("--watch cat"))
            .unwrap_err()
            .to_string();
        assert!(watch.contains("cannot watch"), "{watch}");
    }

    #[test]
    fn wl_copy_copies_its_words_else_stdin() {
        assert!(matches!(
            parse_wl_copy(&args("hello there")).unwrap(),
            Action::Copy { text: Some(text), .. } if text == "hello there"
        ));
        assert!(matches!(
            parse_wl_copy(&args("--type image/png")).unwrap(),
            Action::Copy { text: None, mime: Some(mime), .. } if mime == "image/png"
        ));
    }
}
