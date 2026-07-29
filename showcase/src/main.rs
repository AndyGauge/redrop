//! Companion crate for the redrop tutorial site (see `../site`). Walks through a small,
//! realistic use of `#[redrop::async_drop]`, with the collector's tuning knob (how much
//! concurrent cleanup work it allows) kept in `redrop.toml` instead of hardcoded here.

use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Deserialize)]
struct RedropConfig {
    collector: CollectorConfig,
}

#[derive(Deserialize)]
struct CollectorConfig {
    concurrency_limit: usize,
}

/// Where to load `redrop.toml` from. Overridable with `REDROP_CONFIG` so the same binary can
/// pick up different tuning per environment; falls back to the copy shipped next to this crate.
fn config_path() -> PathBuf {
    std::env::var_os("REDROP_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/redrop.toml")).to_owned())
}

fn load_config(path: &Path) -> RedropConfig {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("couldn't read {}: {err}", path.display()));
    toml::from_str(&text).unwrap_or_else(|err| panic!("couldn't parse {}: {err}", path.display()))
}

static FLUSHED: AtomicUsize = AtomicUsize::new(0);
static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);
static PEAK_IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

/// A stand-in for something that owns a real async resource, e.g. a batching log shipper that
/// needs to flush whatever it's buffered over the network before it can really go away.
#[derive(Default)]
struct LogShipper {
    id: usize,
    buffered_lines: usize,
}

#[redrop::async_drop]
impl LogShipper {
    async fn async_drop(&mut self) {
        let now = IN_FLIGHT.fetch_add(1, Ordering::SeqCst) + 1;
        PEAK_IN_FLIGHT.fetch_max(now, Ordering::SeqCst);

        // Pretend this is "send self.buffered_lines to the log collector over the network".
        tokio::time::sleep(Duration::from_millis(15)).await;

        IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
        let done = FLUSHED.fetch_add(1, Ordering::SeqCst) + 1;
        println!(
            "shipper #{}: flushed {} buffered lines ({done} shippers done so far)",
            self.id, self.buffered_lines
        );
    }
}

#[tokio::main]
async fn main() {
    let config_path = config_path();
    let config = load_config(&config_path);

    redrop::set_concurrency_limit(config.collector.concurrency_limit);
    println!(
        "loaded collector config from {} (concurrency_limit = {})",
        config_path.display(),
        config.collector.concurrency_limit
    );

    const SHIPPERS: usize = 40;
    println!("dropping {SHIPPERS} log shippers back-to-back...");
    for id in 0..SHIPPERS {
        drop(LogShipper { id, buffered_lines: 12 + id });
    }

    redrop::shutdown().await;

    println!(
        "done: {} shippers flushed, peak concurrent flushes was {}",
        FLUSHED.load(Ordering::SeqCst),
        PEAK_IN_FLIGHT.load(Ordering::SeqCst),
    );
}
