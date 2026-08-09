//! Only meaningful with the `journal` and `tokio` features enabled; compiled out entirely
//! otherwise so it doesn't need to stub out feature-gated behavior.
#![cfg(all(feature = "journal", feature = "tokio"))]

use serde::{Deserialize, Serialize};
use std::sync::Mutex;

static COMPLETED: Mutex<Vec<usize>> = Mutex::new(Vec::new());

#[derive(Default, Serialize, Deserialize)]
struct RecoveredResource {
    id: usize,
}

#[redrop::async_drop(journal)]
impl RecoveredResource {
    async fn async_drop(&mut self) {
        COMPLETED.lock().unwrap().push(self.id);
    }
}

#[tokio::test]
async fn init_recovers_journaled_drops_left_by_a_previous_run() {
    let path = std::env::temp_dir().join(format!(
        "redrop-journal-recover-test-{}.json",
        std::process::id()
    ));
    redrop::journal::set_path(&path);

    // Hand-write a journal file, standing in for one a previous, now-dead process left behind
    // after `shutdown_with_timeout` gave up on these two.
    #[derive(Serialize)]
    struct Payload {
        id: usize,
    }
    let records: Vec<serde_json::Value> = vec![1, 2]
        .into_iter()
        .map(|id| {
            serde_json::json!({
                "type_tag": std::any::type_name::<RecoveredResource>(),
                "payload": serde_json::to_vec(&Payload { id }).unwrap(),
            })
        })
        .collect();
    std::fs::write(&path, serde_json::to_vec(&records).unwrap()).unwrap();

    redrop::journal::register::<RecoveredResource>();
    redrop::init();

    redrop::shutdown().await;

    let mut completed = COMPLETED.lock().unwrap().clone();
    completed.sort_unstable();
    assert_eq!(
        completed,
        vec![1, 2],
        "both journaled drops should have been recovered and run"
    );

    assert!(
        !path.exists(),
        "journal file should be removed once its entries are recovered"
    );
}
