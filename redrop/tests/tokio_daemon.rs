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

    // start_periodic_reporting: a callback should fire on the configured interval, on its own,
    // without anything else driving it.
    static REPORTS: AtomicUsize = AtomicUsize::new(0);
    redrop::start_periodic_reporting(Duration::from_millis(30), |stats| {
        assert_eq!(stats.queued, 0, "nothing should be queued at this point in the test");
        assert_eq!(stats.in_flight, 0, "nothing should be in flight at this point in the test");
        REPORTS.fetch_add(1, Ordering::SeqCst);
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let reports_before_shutdown = REPORTS.load(Ordering::SeqCst);
    assert!(
        reports_before_shutdown >= 2,
        "expected multiple reports over 100ms on a 30ms interval, got {reports_before_shutdown}"
    );

    // shutdown() must still be safe to call afterwards, resolve, and stop the reporter too.
    redrop::shutdown().await;
    assert_eq!(COMPLETED.load(Ordering::SeqCst), N);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        REPORTS.load(Ordering::SeqCst),
        reports_before_shutdown,
        "shutdown() should have stopped the periodic reporter"
    );
}
