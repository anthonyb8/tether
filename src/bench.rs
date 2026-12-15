//! `tether bench`: measures the link to the connected laptop against
//! tether's performance budgets, one line per budget and one for what the
//! mirror used, and fails when any is over so a script can gate on it.

use std::sync::atomic::{AtomicU64, Ordering};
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
/// A file saved in a mirrored tree is on a laptop with the mirror on
/// within this.
const SAVE: Duration = Duration::from_secs(2);
/// How long the probe's tree has to reach a laptop the first time, as a
/// tree new to the mirror does, before a save in it can.
#[cfg(target_os = "linux")]
const FIRST_SAVE: Duration = Duration::from_secs(60);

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

    let save = match save() {
        Ok(Some(took)) => (format!("a save in {}", ms(took)), Some(took < SAVE)),
        Ok(None) => ("off on every laptop".into(), None),
        Err(err) => (format!("failed: {err:#}"), Some(false)),
    };

    let percent = |from: u64, to: u64| to.saturating_sub(from) as f64 / 1e6 / secs * 100.0;
    let laptop_cpu = percent(start.laptop_cpu_us, end.laptop_cpu_us);
    let relay_cpu = percent(start.relay_cpu_us, end.relay_cpu_us);
    let bytes_a_minute = end.link_bytes.saturating_sub(start.link_bytes) as f64 / secs * 60.0;
    let mirror_cpu = percent(start.mirror_cpu_us, end.mirror_cpu_us);
    let mirror_bytes = end.mirror_bytes.saturating_sub(start.mirror_bytes) as f64 / secs * 60.0;

    let lines = [
        Line {
            name: "round trip",
            measured: format!("{} median, {} worst", ms(median), ms(worst)),
            budget: ms(ROUND_TRIP),
            ok: Some(median < ROUND_TRIP),
        },
        Line {
            name: "laptop cpu",
            measured: format!("{laptop_cpu:.2}% idle"),
            budget: format!("{IDLE_CPU_PERCENT}%"),
            ok: Some(laptop_cpu < IDLE_CPU_PERCENT),
        },
        Line {
            name: "server cpu",
            measured: format!("{relay_cpu:.2}% idle"),
            budget: format!("{IDLE_CPU_PERCENT}%"),
            ok: Some(relay_cpu < IDLE_CPU_PERCENT),
        },
        Line {
            name: "idle messages",
            measured: format!("{bytes_a_minute:.0} B a minute"),
            budget: format!("{IDLE_BYTES_A_MINUTE:.0} B"),
            ok: Some(bytes_a_minute < IDLE_BYTES_A_MINUTE),
        },
        Line {
            name: "screenshot",
            measured: format!("1 MB in {}", ms(screenshot)),
            budget: ms(SCREENSHOT),
            ok: Some(screenshot < SCREENSHOT),
        },
        Line {
            name: "mirror save",
            measured: save.0,
            budget: ms(SAVE),
            ok: save.1,
        },
        // What the mirror used in the window, left out of the idle lines
        // above, so an agent at work does not fail them; reported, not
        // judged.
        Line {
            name: "mirror use",
            measured: format!("{mirror_cpu:.2}% cpu, {mirror_bytes:.0} B a minute"),
            budget: "none".into(),
            ok: None,
        },
    ];
    for line in &lines {
        let verdict = match line.ok {
            Some(true) => "ok",
            Some(false) => "FAIL",
            None => "-",
        };
        println!(
            "{:<14}{:<32}budget {:<10}{verdict}",
            line.name, line.measured, line.budget
        );
    }
    let judged = lines.iter().filter(|line| line.ok.is_some()).count();
    let failed = lines.iter().filter(|line| line.ok == Some(false)).count();
    if failed > 0 {
        bail!("{failed} of {judged} budgets failed");
    }
    Ok(())
}

struct Line {
    name: &'static str,
    measured: String,
    budget: String,
    /// `None` for a line with no budget, or none to meet, as with the
    /// mirror off.
    ok: Option<bool>,
}

/// How long a probe saved in a mirrored tree takes to reach a laptop with
/// the mirror on, from the save to that laptop taking it, or `None` when no
/// laptop has the mirror on.
fn save() -> Result<Option<Duration>> {
    let on = relay::answers(&Request::MirrorStatus)?
        .iter()
        .any(|ack| ack.error.is_none() && ack.laptop.is_some());
    if !on {
        return Ok(None);
    }
    #[cfg(target_os = "linux")]
    {
        let probe = crate::mirror::probe_tree()?.join("probe");
        // A tree new to the mirror crosses before a save in it can, and a
        // save made before the hub watches it waits for a catch-up, so the
        // first is saved again until one arrives.
        let first = Instant::now() + FIRST_SAVE;
        while let Err(err) = save_probe(&probe) {
            if Instant::now() >= first {
                return Err(err);
            }
            // Not to spin on one that fails at once, as a full disk does.
            thread::sleep(Duration::from_millis(100));
        }
        save_probe(&probe).map(Some)
    }
    #[cfg(not(target_os = "linux"))]
    Ok(None)
}

/// Saves the probe afresh, and waits for a laptop to take it.
#[cfg(target_os = "linux")]
fn save_probe(probe: &std::path::Path) -> Result<Duration> {
    use anyhow::Context;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let text = format!("tether bench's probe, saved at {stamp}\n");
    let path = probe
        .to_str()
        .context("tether's state directory is not UTF-8")?
        .to_owned();
    let hash = *blake3::hash(text.as_bytes()).as_bytes();
    let saved = Instant::now();
    std::fs::write(probe, &text).with_context(|| format!("could not save {}", probe.display()))?;
    ask(&Request::MirrorProbe { path, hash })?;
    Ok(saved.elapsed())
}

/// What the laptop and tether on the server, the hub and the laptop's relay,
/// have used so far.
struct Usage {
    laptop_cpu_us: u64,
    relay_cpu_us: u64,
    link_bytes: u64,
    /// The mirror's, on both machines, which the three above leave out.
    mirror_cpu_us: u64,
    mirror_bytes: u64,
}

fn usage() -> Result<Usage> {
    let ack = ask(&Request::Usage)?;
    match (
        ack.laptop_cpu_us,
        ack.relay_cpu_us,
        ack.link_bytes,
        ack.mirror_cpu_us,
        ack.mirror_bytes,
    ) {
        (
            Some(laptop_cpu_us),
            Some(relay_cpu_us),
            Some(link_bytes),
            Some(mirror_cpu_us),
            Some(mirror_bytes),
        ) => Ok(Usage {
            laptop_cpu_us,
            relay_cpu_us,
            link_bytes,
            mirror_cpu_us,
            mirror_bytes,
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

/// The CPU time the mirror has used in this process, in microseconds, as
/// each [`Charge`] adds it.
static MIRROR_CPU_US: AtomicU64 = AtomicU64::new(0);

/// The CPU time the mirror has used in this process so far.
pub fn mirror_cpu_us() -> u64 {
    MIRROR_CPU_US.load(Ordering::SeqCst)
}

/// The CPU time this process has used apart from the mirror's, which
/// `bench` reports on a line of its own.
pub fn idle_cpu_us() -> Option<u64> {
    cpu_us().map(|total| total.saturating_sub(mirror_cpu_us()))
}

/// Charges the CPU time this thread uses while it is held to the mirror.
pub struct Charge(Option<u64>);

impl Charge {
    pub fn start() -> Charge {
        Charge(thread_cpu_us())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if let (Some(start), Some(end)) = (self.0, thread_cpu_us()) {
            MIRROR_CPU_US.fetch_add(end.saturating_sub(start), Ordering::SeqCst);
        }
    }
}

/// The CPU time the calling thread has used, in microseconds.
fn thread_cpu_us() -> Option<u64> {
    // SAFETY: timespec is plain data, for which all zeroes is a valid value.
    let mut time: libc::timespec = unsafe { std::mem::zeroed() };
    // SAFETY: time is a valid timespec for clock_gettime to fill.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 {
        return None;
    }
    Some(time.tv_sec as u64 * 1_000_000 + time.tv_nsec as u64 / 1_000)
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
