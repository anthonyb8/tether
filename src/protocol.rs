//! The requests and answers that cross the link between the server's relay
//! and the laptop, in either direction, and the hub's socket on the server.
//!
//! A server command sends the hub a [`Request`] over the hub's socket, as one
//! JSON line, and gets an [`Ack`] line back. The hub passes the request to the
//! newest laptop's relay, which forwards it over the link ([`crate::link`])
//! and passes the laptop's ack back.
//!
//! The link encodes them with postcard, which writes neither field names nor
//! tags, so these types keep serde's default layout: no internal tags, no
//! flattened or skipped fields, none of which postcard can read back. A field
//! is added at the end, with [`crate::link::VERSION`] raised.

use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Request {
    /// Open a URL in the laptop's tether browser.
    Open { url: String },
    /// Show a desktop notification on the laptop.
    Notify { text: String },
    /// Who is connected; answered by the hub itself.
    Status,
    /// Answered at once, so `bench` can time a round trip.
    Ping,
    /// The laptop's CPU time so far, to which the relay adds its own and the
    /// bytes it has carried, and the hub its own CPU time, so `bench` can
    /// measure them over a window.
    Usage,
}

impl Request {
    /// How long the side that sends it waits for the other's ack. A request
    /// that moves more data, or that a person waits on less, can take longer
    /// without holding up the rest.
    pub fn timeout(&self) -> Duration {
        match self {
            // Launching a browser or a notifier is quick, and a caller such
            // as `$BROWSER` falls back when it fails.
            Request::Open { .. } | Request::Notify { .. } | Request::Usage | Request::Status => {
                Duration::from_secs(2)
            }
            // A round trip's budget is 100 ms, so a second means the link is stuck.
            Request::Ping => Duration::from_secs(1),
        }
    }

    /// Whether it is one of `bench`'s own requests, which the link leaves out
    /// of the bytes it counts, so they do not count as the traffic they
    /// measure.
    pub fn is_bench(&self) -> bool {
        matches!(self, Request::Ping | Request::Usage)
    }
}

/// The answer to a [`Request`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    /// `None` when it worked, else a one-line reason.
    pub error: Option<String>,
    /// For a status request: the laptop's name and how many seconds it has
    /// been connected.
    pub laptop: Option<String>,
    pub connected_secs: Option<u64>,
    /// For a usage request: the CPU time `tether connect` on the laptop and
    /// tether on the server (the relay and the hub) have each used, in
    /// microseconds, and the bytes the relay has carried each way, leaving
    /// out `bench`'s own.
    pub laptop_cpu_us: Option<u64>,
    pub relay_cpu_us: Option<u64>,
    pub link_bytes: Option<u64>,
    /// For a status request: why the link is off though the laptop is
    /// connected, naming the side whose tether to upgrade.
    pub upgrade: Option<String>,
}

impl Ack {
    pub fn ok() -> Ack {
        Ack::default()
    }

    pub fn error(reason: impl Into<String>) -> Ack {
        Ack {
            error: Some(reason.into()),
            ..Ack::ok()
        }
    }
}

/// Only web pages may be opened: a request cannot reach a file, a custom URL
/// scheme or a browser flag on the laptop.
pub fn check_url(url: &str) -> Result<(), String> {
    let lower = url.to_ascii_lowercase();
    let web = lower.starts_with("http://") || lower.starts_with("https://");
    if !web || url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!(
            "only http and https URLs can be opened, not {url:?}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_web_urls_pass() {
        for ok in ["http://localhost:5173/", "HTTPS://example.com/a?b=c"] {
            assert!(check_url(ok).is_ok(), "{ok}");
        }
        for bad in [
            "file:///etc/passwd",
            "javascript:alert(1)",
            "--disable-web-security",
            "localhost:5173",
            "http://a b",
            "http://a\nb",
        ] {
            assert!(check_url(bad).is_err(), "{bad}");
        }
    }
}
