//! Demonstrates redrop under a burst of drops: many values are dropped back-to-back while the
//! `tokio`-feature background daemon is already draining the queue concurrently, bounded by
//! `set_concurrency_limit`. Run with:
//!
//!     cargo run -p redrop --example load --features tokio

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static COMPLETED: AtomicUsize = AtomicUsize::new(0);
static CONCURRENT: AtomicUsize = AtomicUsize::new(0);
static MAX_CONCURRENT: AtomicUsize = AtomicUsize::new(0);

#[derive(Default)]
struct SlowConnection {
    id: usize,
}

#[redrop::async_drop]
impl SlowConnection {
    async fn async_drop(&mut self) {
        let now = CONCURRENT.fetch_add(1, Ordering::SeqCst) + 1;
        MAX_CONCURRENT.fetch_max(now, Ordering::SeqCst);

        // Pretend to do real async cleanup (flushing a socket, closing a session, ...).
        tokio::time::sleep(Duration::from_millis(20)).await;

        CONCURRENT.fetch_sub(1, Ordering::SeqCst);
        let done = COMPLETED.fetch_add(1, Ordering::SeqCst) + 1;
        println!("async_drop finished for connection #{} ({done} total)", self.id);
    }
}

#[tokio::main]
async fn main() {
    redrop::set_concurrency_limit(8);

    const N: usize = 200;
    println!("dropping {N} connections back-to-back...");
    for id in 0..N {
        drop(SlowConnection { id });
    }

    // The tokio-feature background daemon is already draining these concurrently in the
    // background (up to the configured limit) while we do this. `shutdown` is what guarantees
    // every one of them has actually finished before the process exits.
    redrop::shutdown().await;

    println!(
        "done: {} connections cleaned up, peak concurrency was {}",
        COMPLETED.load(Ordering::SeqCst),
        MAX_CONCURRENT.load(Ordering::SeqCst),
    );
}
