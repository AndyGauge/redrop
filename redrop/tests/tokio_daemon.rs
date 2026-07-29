//! Only meaningful with the `tokio` feature enabled; compiled out entirely otherwise so it
//! doesn't need to stub out feature-gated behavior.
#![cfg(feature = "tokio")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static COMPLETED: AtomicUsize = AtomicUsize::new(0);

#[derive(Default)]
struct Job;

#[redrop::async_drop]
impl Job {
    async fn async_drop(&mut self) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        COMPLETED.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn background_daemon_drains_without_explicit_shutdown() {
    const N: usize = 20;
    for _ in 0..N {
        drop(Job);
    }

    // Give the background daemon a chance to run ahead of any explicit shutdown call, proving
    // it's actually draining continuously rather than only on shutdown.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        COMPLETED.load(Ordering::SeqCst),
        N,
        "background daemon should have drained the queue on its own"
    );

    // shutdown() must still be safe to call afterwards and resolve immediately.
    redrop::shutdown().await;
    assert_eq!(COMPLETED.load(Ordering::SeqCst), N);
}
