//! Test-only helper binary for the `journal_race` integration test (see
//! `../tests/journal_race.rs`), which spawns two copies of this process pointed at the same
//! journal file to prove only one of them actually recovers it.
//!
//! `--tag` prints `RaceResource`'s journal type tag and exits, so the test can build a journal
//! fixture without needing to guess how `std::any::type_name` mangles this binary's crate path.
//! Otherwise, this registers `RaceResource`, calls `redrop::init()`, and reports what happened
//! over stdout. `REDROP_TEST_JOURNAL_PATH` and `REDROP_TEST_INIT_HOLD_MS` (the latter read
//! directly by `redrop::journal::init` itself) let the test control both processes precisely.

use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
struct RaceResource {
    id: usize,
}

#[redrop::async_drop(journal)]
impl RaceResource {
    async fn async_drop(&mut self) {
        println!("RECOVERED {}", self.id);
    }
}

fn main() {
    if std::env::args().any(|arg| arg == "--tag") {
        println!(
            "{}",
            <RaceResource as redrop::journal::Journaled>::type_tag()
        );
        return;
    }

    let rt = tokio::runtime::Runtime::new().expect("build tokio runtime");
    rt.block_on(async {
        redrop::journal::register::<RaceResource>();
        if let Ok(path) = std::env::var("REDROP_TEST_JOURNAL_PATH") {
            redrop::journal::set_path(path);
        }
        redrop::init();
        redrop::shutdown().await;
        println!("DONE");
    });
}
