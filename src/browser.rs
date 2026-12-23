//! The laptop's tether browser: a Chromium-family browser or Firefox with its
//! own profile whose traffic, `localhost` included, goes through the SOCKS
//! proxy to the server. The rest of the laptop's browsing is untouched.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

use crate::config::{self, Settings};
use crate::service::desktop_env;
use crate::spawn::detached;

/// Chromium-family browsers by command name, in order of preference.
const CHROMIUM_COMMANDS: &[&str] = &[
    "chromium",
    "chromium-browser",
    "google-chrome-stable",
    "google-chrome",
    "brave",
    "brave-browser",
    "microsoft-edge",
];

/// The same browsers as macOS installs them.
const CHROMIUM_APPS: &[&str] = &[
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
    "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
];

/// Firefox by command name, then as macOS installs it, used when no
/// Chromium-family browser is.
const FIREFOX: &[&str] = &[
    "firefox",
    "/Applications/Firefox.app/Contents/MacOS/firefox",
];

/// Opens the tether browser at `url`, or a new window without one. A profile
/// that is already open takes the URL as a new tab.
pub fn launch(settings: &Settings, url: Option<&str>) -> Result<()> {
    let browser = find(settings.browser.as_deref())?;
    let mut cmd = Command::new(&browser);
    if is_firefox(&browser) {
        let profile = config::dir()?.join("firefox");
        firefox_profile(&profile, settings.port)?;
        cmd.arg("--profile").arg(&profile);
        if let Some(url) = url {
            cmd.args(["--new-tab", url]);
        }
    } else {
        cmd.args(chromium_args(
            &config::dir()?.join("chromium"),
            settings.port,
            settings.debug_port,
        ));
        if let Some(url) = url {
            cmd.arg(url);
        }
    }
    detached(desktop_env(&mut cmd))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("could not run {}", browser.display()))?;
    Ok(())
}

/// Whether the browser tether would open can be driven through `debug_port`,
/// or why not.
pub fn check_debuggable(settings: &Settings) -> Result<()> {
    if is_firefox(&find(settings.browser.as_deref())?) {
        bail!(
            "debug_port does not work with Firefox; it needs a Chromium-family browser, set as browser in ~/.config/tether/config.toml"
        );
    }
    Ok(())
}

/// The flags that make a Chromium profile the tether browser, listening for
/// the Chrome DevTools Protocol on `debug_port` if any. Chrome takes that
/// only for a profile other than the default, which this one is.
fn chromium_args(profile: &Path, port: u16, debug_port: Option<u16>) -> Vec<String> {
    let mut args = vec![
        format!("--user-data-dir={}", profile.display()),
        format!("--proxy-server=socks5://127.0.0.1:{port}"),
        // Removes Chromium's built-in bypass for localhost, which is the
        // point: without it localhost would stay on the laptop. A socks5
        // proxy also resolves names on the server.
        "--proxy-bypass-list=<-loopback>".into(),
        "--no-first-run".into(),
        "--no-default-browser-check".into(),
    ];
    if let Some(debug_port) = debug_port {
        args.push(format!("--remote-debugging-port={debug_port}"));
        args.push("--remote-debugging-address=127.0.0.1".into());
    }
    args
}

fn is_firefox(browser: &Path) -> bool {
    browser
        .file_name()
        .is_some_and(|name| name.to_string_lossy().to_lowercase().contains("firefox"))
}

/// Writes the profile's `user.js`, which Firefox applies at every start, so a
/// changed port takes effect without touching the profile by hand.
fn firefox_profile(profile: &Path, port: u16) -> Result<()> {
    std::fs::create_dir_all(profile)
        .with_context(|| format!("could not create {}", profile.display()))?;
    let prefs = format!(
        r#"// Written by tether at every launch; edits here are lost.
user_pref("network.proxy.type", 1);
user_pref("network.proxy.socks", "127.0.0.1");
user_pref("network.proxy.socks_port", {port});
user_pref("network.proxy.socks_version", 5);
user_pref("network.proxy.socks_remote_dns", true);
user_pref("network.proxy.socks5_remote_dns", true);
user_pref("network.proxy.no_proxies_on", "");
// Without this Firefox never proxies localhost, which would stay the laptop's.
user_pref("network.proxy.allow_hijacking_localhost", true);
user_pref("browser.shell.checkDefaultBrowser", false);
"#
    );
    let path = profile.join("user.js");
    std::fs::write(&path, prefs).with_context(|| format!("could not write {}", path.display()))
}

/// The configured browser, else the first Chromium-family one installed,
/// else Firefox.
fn find(configured: Option<&str>) -> Result<PathBuf> {
    if let Some(browser) = configured {
        return which(browser)
            .with_context(|| format!("the configured browser {browser:?} was not found"));
    }
    CHROMIUM_COMMANDS
        .iter()
        .find_map(|name| which(name))
        .or_else(|| {
            CHROMIUM_APPS
                .iter()
                .map(PathBuf::from)
                .find(|path| path.is_file())
        })
        .or_else(|| FIREFOX.iter().find_map(|name| which(name)))
        .context(
            "no supported browser found; install Chromium, Chrome or Firefox, or set browser in ~/.config/tether/config.toml",
        )
}

/// A command name looked up on PATH, or a path that exists.
fn which(name: &str) -> Option<PathBuf> {
    if name.contains('/') {
        let path = PathBuf::from(name);
        return path.is_file().then_some(path);
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(name))
        .find(|path| path.is_file())
}

/// `tether browser`: makes sure `connect` is running, starting it in the
/// background when it is not, then opens a tether browser window.
pub fn browser(host: Option<String>) -> Result<()> {
    let settings = Settings::load(host.clone())?;
    if !crate::connect::proxy_up(settings.port) {
        crate::service::start(host)?;
    }
    if settings.debug_port.is_some()
        && let Err(err) = check_debuggable(&settings)
    {
        eprintln!("tether: {err:#}");
    }
    launch(&settings, None)
}
