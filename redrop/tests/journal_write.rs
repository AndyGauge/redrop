//! Only meaningful with the `journal` and `tokio` features enabled; compiled out entirely
//! otherwise so it doesn't need to stub out feature-gated behavior.
#![cfg(all(feature = "journal", feature = "tokio"))]

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static STARTED: AtomicUsize = AtomicUsize::new(0);

/// Its `async_drop` never resolves, guaranteeing `shutdown_with_timeout`'s deadline elapses
/// while it's still outstanding, no matter how the scheduler happens to interleave things.
#[derive(Default, Serialize, Deserialize)]
struct StuckResource {
    id: usize,
}

#[redrop::async_drop(journal)]
impl StuckResource {
    async fn async_drop(&mut self) {
        STARTED.fetch_add(1, Ordering::SeqCst);
        futures::future::pending::<()>().await;
    }
}

#[tokio::test]
async fn timeout_journals_still_outstanding_journaled_drops() {
    let path = std::env::temp_dir().join(format!(
        "redrop-journal-write-test-{}.json",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    redrop::journal::set_path(&path);

    const N: usize = 3;
    for id in 0..N {
        drop(StuckResource { id });
    }

    // Give the daemon a chance to actually admit these into "running" before the deadline hits,
    // so this also exercises the in-flight (not just queued) path.
    tokio::time::sleep(Duration::from_millis(20)).await;

    redrop::shutdown_with_timeout(Duration::from_millis(50)).await;

    assert_eq!(
        STARTED.load(Ordering::SeqCst),
        N,
        "all {N} should have started running"
    );

    let bytes = std::fs::read(&path).expect("journal file should have been written");
    let records: Vec<serde_json::Value> =
        serde_json::from_slice(&bytes).expect("journal file should be valid JSON");
    assert_eq!(
        records.len(),
        N,
        "all {N} outstanding drops should have been journaled"
    );
    for record in &records {
        assert_eq!(
            record["type_tag"].as_str().unwrap(),
            std::any::type_name::<StuckResource>(),
            "journaled entries should be tagged with the dropped type"
        );
    }

    let _ = std::fs::remove_file(&path);
}
