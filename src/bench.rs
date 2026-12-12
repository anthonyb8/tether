//! `tether bench`: measures the link to the connected laptop against
//! tether's performance budgets, one line per budget, and fails when any is
//! over so a script can gate on it.

use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};

use crate::protocol::{Ack, Request};
use crate::relay;

/// Idle use is near nothing: under half a percent of one core.
const IDLE_CPU_PERCENT: f64 = 0.5;
/// tether's own messages on an idle link, a minute. ssh's keepalives are
/// not counted: the relay cannot see them.
const IDLE_BYTES_A_MINUTE: f64 = 1024.0;
/// Text copied on one side pastes on the other within this.
const ROUND_TRIP: Duration = Duration::from_millis(100);
/// How many round trips to time.
const PINGS: usize = 20;
/// A screenshot taken on the laptop is readable on the server within this.
const SCREENSHOT: Duration = Duration::from_secs(1);
/// The size of the screenshot timed: 1 MB, a large PNG of a 1080p screen.
pub const SAMPLE: usize = 1_000_000;

pub fn bench(window: Duration) -> Result<()> {
    let start = usage()?;
    let started = Instant::now();
    thread::sleep(window);
    let end = usage()?;
    let secs = started.elapsed().as_secs_f64();

    let mut trips = Vec::with_capacity(PINGS);
    for _ in 0..PINGS {
        let sent = Instant::now();
        ask(&Request::Ping)?;
        trips.push(sent.elapsed());
    }
    trips.sort();
    let (median, worst) = (trips[PINGS / 2], trips[PINGS - 1]);

    // The laptop sends it on the bulk stream, as a screenshot's bytes go,
    // and the hub checks it whole, as it does a screenshot's, before
    // answering.
    let sent = Instant::now();
    ask(&Request::Sample)?;
    let screenshot = sent.elapsed();

    let percent = |from: u64, to: u64| to.saturating_sub(from) as f64 / 1e6 / secs * 100.0;
    let laptop_cpu = percent(start.laptop_cpu_us, end.laptop_cpu_us);
    let relay_cpu = percent(start.relay_cpu_us, end.relay_cpu_us);
    let bytes_a_minute = end.link_bytes.saturating_sub(start.link_bytes) as f64 / secs * 60.0;

    let lines = [
        Line {
            name: "round trip",
            measured: format!("{} median, {} worst", ms(median), ms(worst)),
            budget: ms(ROUND_TRIP),
            ok: median < ROUND_TRIP,
        },
        Line {
            name: "laptop cpu",
            measured: format!("{laptop_cpu:.2}% idle"),
            budget: format!("{IDLE_CPU_PERCENT}%"),
            ok: laptop_cpu < IDLE_CPU_PERCENT,
        },
        Line {
            name: "server cpu",
            measured: format!("{relay_cpu:.2}% idle"),
            budget: format!("{IDLE_CPU_PERCENT}%"),
            ok: relay_cpu < IDLE_CPU_PERCENT,
        },
        Line {
            name: "idle messages",
            measured: format!("{bytes_a_minute:.0} B a minute"),
            budget: format!("{IDLE_BYTES_A_MINUTE:.0} B"),
            ok: bytes_a_minute < IDLE_BYTES_A_MINUTE,
        },
        Line {
            name: "screenshot",
            measured: format!("1 MB in {}", ms(screenshot)),
            budget: ms(SCREENSHOT),
            ok: screenshot < SCREENSHOT,
        },
    ];
    for line in &lines {
        let verdict = if line.ok { "ok" } else { "FAIL" };
        println!(
            "{:<14}{:<32}budget {:<10}{verdict}",
            line.name, line.measured, line.budget
        );
    }
    let failed = lines.iter().filter(|line| !line.ok).count();
    if failed > 0 {
        bail!("{failed} of {} budgets failed", lines.len());
    }
    Ok(())
}

struct Line {
    name: &'static str,
    measured: String,
    budget: String,
    ok: bool,
}

/// What the laptop and tether on the server, the hub and the laptop's relay,
/// have used so far.
struct Usage {
    laptop_cpu_us: u64,
    relay_cpu_us: u64,
    link_bytes: u64,
}

fn usage() -> Result<Usage> {
    let ack = ask(&Request::Usage)?;
    match (ack.laptop_cpu_us, ack.relay_cpu_us, ack.link_bytes) {
        (Some(laptop_cpu_us), Some(relay_cpu_us), Some(link_bytes)) => Ok(Usage {
            laptop_cpu_us,
            relay_cpu_us,
            link_bytes,
        }),
        _ => bail!("the laptop or the relay did not report its usage; update tether on both"),
    }
}

/// Asks the newest laptop, failing when none is connected or the request
/// failed.
fn ask(request: &Request) -> Result<Ack> {
    match relay::ask(request)? {
        None => bail!("no laptop connected"),
        Some(Ack {
            error: Some(reason),
            ..
        }) => bail!("{reason}"),
        Some(ack) => Ok(ack),
    }
}

/// What the laptop sends for [`Request::Sample`]: bytes that look random,
/// so a link that compresses gains nothing on them, as on a real PNG.
pub fn sample() -> Vec<u8> {
    let mut bytes = vec![0; SAMPLE];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    bytes
}

fn ms(duration: Duration) -> String {
    format!("{:.1} ms", duration.as_secs_f64() * 1000.0)
}

/// The CPU time this process has used, user and system, in microseconds.
pub fn cpu_us() -> Option<u64> {
    // SAFETY: rusage is plain data, for which all zeroes is a valid value.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: usage is a valid rusage for getrusage to fill.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return None;
    }
    let us = |t: libc::timeval| t.tv_sec as u64 * 1_000_000 + t.tv_usec as u64;
    Some(us(usage.ru_utime) + us(usage.ru_stime))
}
