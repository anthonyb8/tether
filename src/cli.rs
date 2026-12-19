//! The command line: every subcommand tether has, and its arguments.

use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "tether", version, about, propagate_version = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Share a local port with your tailnet over HTTPS and print its address
    Share {
        /// The local port a dev server listens on
        #[arg(value_parser = port)]
        port: u16,
        /// Put it on the internet with Tailscale Funnel, on the first free of
        /// HTTPS ports 443, 8443 and 10000
        #[arg(long)]
        public: bool,
    },
    /// Stop sharing a port, with the tailnet and publicly
    Unshare {
        #[arg(value_parser = port)]
        port: u16,
    },
    /// List the ports being shared
    Shares,
    /// Print the HTTPS address a port is reached at once shared, for start scripts
    Origin {
        #[arg(value_parser = port)]
        port: u16,
    },
    /// Connect this laptop to the server in the background, from now and at every login
    Connect {
        /// The server's SSH host (default: TETHER_HOST, the config file, else "server")
        host: Option<String>,
        /// Run in this terminal instead, until Ctrl-C
        #[arg(long, conflicts_with = "stop")]
        foreground: bool,
        /// Disconnect, and stop connecting at login
        #[arg(long, conflicts_with = "host")]
        stop: bool,
    },
    /// Carry requests from the server to the connected laptop (started by connect)
    Relay {
        /// The laptop's name, shown by status
        #[arg(long, default_value = "laptop")]
        from: String,
    },
    /// Serve every connected laptop from one process on the server (started by relay)
    Hub,
    /// Open a URL in the connected laptop's browser
    Open {
        /// An http or https URL, such as http://localhost:5173
        url: String,
    },
    /// Show a desktop notification on the connected laptop
    Notify {
        /// The message; several words are joined with spaces
        #[arg(required = true)]
        text: Vec<String>,
    },
    /// Show whether a laptop is connected, from where and since when
    Status,
    /// Measure the link to the connected laptop against tether's performance budgets
    Bench {
        /// Seconds to measure idle use over; longer gives steadier numbers
        #[arg(long, default_value_t = 10)]
        window: u64,
    },
    /// Open a browser on the laptop whose localhost is the server's
    Browser {
        /// The server's SSH host (default: TETHER_HOST, the config file, else "server")
        host: Option<String>,
    },
    /// Pause, resume or check sharing this machine's clipboard with the others
    Clipboard {
        #[command(subcommand)]
        action: ClipboardAction,
    },
    /// Check the mirror of the server's trees on the laptop
    Mirror {
        #[command(subcommand)]
        action: MirrorAction,
    },
    /// On the laptop, while the server is down, carry on with every mirrored tree here
    Takeover {
        /// Take over even though the server is still reachable
        #[arg(long)]
        force: bool,
    },
    /// On the laptop, once the server is back, hand every tree taken over back to it
    Handback {
        /// In a tree changed on both since the takeover, the version that wins; the other is saved
        #[arg(long, value_enum)]
        keep: Option<Side>,
    },
}

/// A side of the link, for `handback --keep`.
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum Side {
    Laptop,
    Server,
}

#[derive(Debug, Subcommand)]
pub enum ClipboardAction {
    /// Keep copies on this machine, and others' off it, until resume
    Pause,
    /// Share the clipboard again
    Resume,
    /// Say whether the clipboard is shared, paused or off, and why
    Status,
}

#[derive(Debug, Subcommand)]
pub enum MirrorAction {
    /// List each mirrored tree and how far behind the laptop's copy is
    Status,
}

/// A TCP port to share: 1 to 65535.
fn port(arg: &str) -> Result<u16, String> {
    match arg.parse::<u16>() {
        Ok(0) | Err(_) => Err(format!("{arg} is not a port (1 to 65535)")),
        Ok(port) => Ok(port),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_port_must_be_1_to_65535() {
        for bad in ["0", "65536", "-1", "http"] {
            assert!(
                Cli::try_parse_from(["tether", "share", bad]).is_err(),
                "{bad} was accepted"
            );
        }
        assert!(Cli::try_parse_from(["tether", "share", "65535"]).is_ok());
    }
}
