mod bench;
mod browser;
mod cli;
mod clipboard;
mod config;
mod connect;
mod debug;
mod hub;
mod images;
#[cfg(target_os = "linux")]
mod inotify;
mod laptop;
mod link;
mod mirror;
mod protocol;
mod relay;
mod screenshots;
mod service;
mod share;
mod spawn;
mod standin;
mod state;
mod tailscale;
#[cfg(target_os = "linux")]
mod wayland;
#[cfg(target_os = "linux")]
mod x11;

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;

use cli::{Cli, ClipboardAction, Command, MirrorAction, Side};

fn main() -> ExitCode {
    // Run as wl-paste, wl-copy or xclip, through a link the relay made.
    if let Some(tool) = standin::called_as() {
        return standin::run(tool);
    }
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Share { port, public } => share::share(port, public),
        Command::Unshare { port } => share::unshare(port),
        Command::Shares => share::shares(),
        Command::Origin { port } => share::origin(port),
        Command::Connect { stop: true, .. } => service::stop(),
        Command::Connect {
            host,
            foreground: true,
            ..
        } => connect::connect(host),
        Command::Connect { host, .. } => service::start(host),
        Command::Relay { from } => relay::relay(from),
        Command::Hub => hub::hub(),
        Command::Open { url } => relay::open(url),
        Command::Status => relay::status(),
        Command::Bench { window } => bench::bench(Duration::from_secs(window)),
        Command::Browser { host } => browser::browser(host),
        Command::Notify { text } => relay::notify(text.join(" ")),
        Command::Clipboard { action } => match action {
            ClipboardAction::Pause => clipboard::pause(),
            ClipboardAction::Resume => clipboard::resume(),
            ClipboardAction::Status => clipboard::status(),
        },
        Command::Mirror { action } => match action {
            MirrorAction::Status => mirror::status(),
        },
        Command::Takeover { force } => mirror::takeover::takeover(force),
        Command::Handback { keep } => mirror::handback::handback(keep.map(|side| match side {
            Side::Laptop => protocol::Keep::Laptop,
            Side::Server => protocol::Keep::Server,
        })),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("tether: {err:#}");
            ExitCode::FAILURE
        }
    }
}
