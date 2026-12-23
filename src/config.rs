//! Where the laptop connects: the server's SSH host and the local SOCKS port,
//! and which browser and screenshot folder it uses.
//!
//! Each setting comes from, in order: the command line, the environment
//! (`TETHER_HOST`, `TETHER_PORT`), `~/.config/tether/config.toml`, then a
//! default that matches devproxy's, so moving over changes nothing.

use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

const DEFAULT_HOST: &str = "server";
const DEFAULT_PORT: u16 = 1080;

/// `~/.config/tether/config.toml`. Every key is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub browser: Option<String>,
    pub screenshots: Option<String>,
    pub debug_port: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub host: String,
    pub port: u16,
    pub browser: Option<String>,
    /// The folder screenshots are saved in, `None` for the desktop's own
    /// ([`crate::screenshots::folder`]).
    pub screenshots: Option<PathBuf>,
    /// The loopback port, on the laptop and the server alike, on which the
    /// tether browser takes the Chrome DevTools Protocol ([`crate::debug`]);
    /// `None`, the default, for not at all.
    pub debug_port: Option<u16>,
}

impl Settings {
    /// Settings for this run, with `host` given on the command line if any.
    pub fn load(host: Option<String>) -> Result<Settings> {
        let file = read_file()?;
        Settings::resolve(host, |name| std::env::var(name).ok(), file)
    }

    fn resolve(
        host: Option<String>,
        env: impl Fn(&str) -> Option<String>,
        file: File,
    ) -> Result<Settings> {
        let port = match env("TETHER_PORT").filter(|v| !v.is_empty()) {
            Some(port) => port
                .parse()
                .ok()
                .filter(|&port| port != 0)
                .with_context(|| format!("TETHER_PORT={port} is not a port (1 to 65535)"))?,
            None => file.port.unwrap_or(DEFAULT_PORT),
        };
        if let Some(debug_port) = file.debug_port {
            ensure!(debug_port != 0, "debug_port = 0 is not a port (1 to 65535)");
            ensure!(
                debug_port != port,
                "debug_port = {debug_port} is the SOCKS proxy's port; pick another"
            );
        }
        let host = host
            .or_else(|| env("TETHER_HOST").filter(|v| !v.is_empty()))
            .or(file.host)
            .unwrap_or_else(|| DEFAULT_HOST.to_owned());
        // `~/` as a shell reads it, since that is how a path is written in
        // a config file; HOME is set wherever tether runs.
        let screenshots = file.screenshots.map(|dir| match dir.strip_prefix("~/") {
            Some(rest) => PathBuf::from(env("HOME").unwrap_or_default()).join(rest),
            None => PathBuf::from(dir),
        });
        Ok(Settings {
            host,
            port,
            browser: file.browser,
            screenshots,
            debug_port: file.debug_port,
        })
    }
}

/// tether's own config directory: `$XDG_CONFIG_HOME/tether`, else
/// `~/.config/tether`, on macOS too, where a CLI's dotfiles live by habit.
pub fn dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_CONFIG_HOME").filter(|d| !d.is_empty()) {
        return Ok(PathBuf::from(dir).join("tether"));
    }
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".config/tether"))
}

/// tether's cache directory: `$XDG_CACHE_HOME/tether`, else
/// `~/.cache/tether`, for what may be lost but is worth keeping across
/// logins.
pub fn cache_dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_CACHE_HOME").filter(|d| !d.is_empty()) {
        return Ok(PathBuf::from(dir).join("tether"));
    }
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".cache/tether"))
}

/// tether's durable state directory: `$XDG_STATE_HOME/tether`, else
/// `~/.local/state/tether`, for what has to outlive a reboot, as the
/// mirror's copies and which machine is in charge do.
pub fn state_dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_STATE_HOME").filter(|d| !d.is_empty()) {
        return Ok(PathBuf::from(dir).join("tether"));
    }
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".local/state/tether"))
}

/// Where tether keeps its socket and state for this login:
/// `$XDG_RUNTIME_DIR`; without that variable, which a session started
/// outside PAM lacks, the same `/run/user/<uid>` it would name, so every
/// tether on the machine agrees; failing that, as on macOS,
/// `~/.cache/tether`.
pub fn runtime_dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR").filter(|d| !d.is_empty()) {
        return Ok(PathBuf::from(dir));
    }
    // SAFETY: getuid cannot fail.
    let run = PathBuf::from(format!("/run/user/{}", unsafe { libc::getuid() }));
    if run.is_dir() {
        return Ok(run);
    }
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".cache/tether"))
}

fn read_file() -> Result<File> {
    let path = dir()?.join("config.toml");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            toml::from_str(&text).with_context(|| format!("could not read {}", path.display()))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(File::default()),
        Err(err) => Err(err).with_context(|| format!("could not read {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env<'a>(vars: &'a [(&str, &str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            vars.iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn defaults_match_devproxy() {
        let s = Settings::resolve(None, env(&[]), File::default()).unwrap();
        assert_eq!((s.host.as_str(), s.port), ("server", 1080));
    }

    #[test]
    fn the_command_line_beats_the_environment_which_beats_the_file() {
        let file = || File {
            host: Some("file-host".into()),
            port: Some(2000),
            ..File::default()
        };
        let vars = [("TETHER_HOST", "env-host"), ("TETHER_PORT", "3000")];

        let s = Settings::resolve(Some("arg-host".into()), env(&vars), file()).unwrap();
        assert_eq!((s.host.as_str(), s.port), ("arg-host", 3000));

        let s = Settings::resolve(None, env(&vars), file()).unwrap();
        assert_eq!((s.host.as_str(), s.port), ("env-host", 3000));

        let s = Settings::resolve(None, env(&[]), file()).unwrap();
        assert_eq!((s.host.as_str(), s.port), ("file-host", 2000));
    }

    #[test]
    fn a_screenshot_folder_under_home_is_written_with_a_tilde() {
        let file = File {
            screenshots: Some("~/Pictures/Shots".into()),
            ..File::default()
        };
        let s = Settings::resolve(None, env(&[("HOME", "/home/me")]), file).unwrap();
        assert_eq!(
            s.screenshots,
            Some(PathBuf::from("/home/me/Pictures/Shots"))
        );
    }

    #[test]
    fn a_debug_port_that_could_never_work_is_refused() {
        for (debug_port, why) in [(0, "not a port"), (1080, "SOCKS proxy's port")] {
            let file = File {
                debug_port: Some(debug_port),
                ..File::default()
            };
            let err = Settings::resolve(None, env(&[]), file)
                .unwrap_err()
                .to_string();
            assert!(err.contains(why), "{err}");
        }
    }

    #[test]
    fn a_bad_tether_port_is_refused_by_name() {
        let err = Settings::resolve(None, env(&[("TETHER_PORT", "socks")]), File::default())
            .unwrap_err()
            .to_string();
        assert!(err.contains("TETHER_PORT=socks"), "{err}");
    }
}
