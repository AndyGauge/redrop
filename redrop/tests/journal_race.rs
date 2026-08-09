//! Only meaningful with the `journal` and `tokio` features enabled; compiled out entirely
//! otherwise so it doesn't need to stub out feature-gated behavior.
//!
//! Spawns two real OS processes (the `journal_race` example) pointed at the same journal file to
//! prove `redrop::init()`'s lock actually arbitrates between them: only one should recover and
//! run the journaled drop, and the other should back off instead of running it a second time.
#![cfg(all(feature = "journal", feature = "tokio"))]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

fn cargo() -> String {
    std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string())
}

/// Builds the `journal_race` example once, up front, so the timed section below launches an
/// already-compiled binary directly instead of going through `cargo run` -- which would have
/// each of the two racing processes independently contend on cargo's target-directory build
/// lock, making the timing this test depends on unreliable.
fn build_example() {
    let status = Command::new(cargo())
        .arg("build")
        .arg("--quiet")
        .arg("--manifest-path")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .arg("--example")
        .arg("journal_race")
        .arg("--features")
        .arg("journal,tokio")
        .status()
        .expect("run cargo build for the journal_race example");
    assert!(status.success(), "failed to build the journal_race example");
}

/// Where `build_example` just placed the binary: a sibling `examples/` directory next to this
/// test binary's own `deps/` directory, which is how Cargo lays out the target dir.
fn example_binary_path() -> PathBuf {
    let mut path = std::env::current_exe().expect("current test executable path");
    path.pop(); // this test binary's file name
    if path.ends_with("deps") {
        path.pop();
    }
    path.push("examples");
    path.push(if cfg!(windows) {
        "journal_race.exe"
    } else {
        "journal_race"
    });
    path
}

fn example_command(binary: &Path, journal_path: &Path) -> Command {
    let mut cmd = Command::new(binary);
    cmd.env("REDROP_TEST_JOURNAL_PATH", journal_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

fn run(cmd: &mut Command) -> Output {
    cmd.output().expect("run journal_race example")
}

#[test]
fn second_process_backs_off_while_first_is_recovering() {
    build_example();
    let binary = example_binary_path();
    assert!(
        binary.is_file(),
        "expected a built example binary at {}",
        binary.display()
    );

    let dir = std::env::temp_dir().join(format!("redrop-journal-race-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    let journal_path = dir.join("race.journal");
    let lock_path = dir.join("race.journal.lock");
    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&lock_path);

    // Learn RaceResource's real type tag from the compiled example itself, rather than guessing
    // how `std::any::type_name` mangles an example binary's crate path.
    let tag_output = run(example_command(&binary, &journal_path).arg("--tag"));
    assert!(
        tag_output.status.success(),
        "tag lookup failed: {tag_output:?}"
    );
    let tag = String::from_utf8_lossy(&tag_output.stdout)
        .trim()
        .to_string();
    assert!(!tag.is_empty(), "expected a non-empty type tag");

    // Seed a journal file as if a previous process crashed with one pending drop.
    let record = serde_json::json!({
        "type_tag": tag,
        "payload": serde_json::to_vec(&serde_json::json!({ "id": 7 })).unwrap(),
    });
    std::fs::write(&journal_path, serde_json::to_vec(&vec![record]).unwrap())
        .expect("write journal fixture");

    // Process A: holds the recovery lock for 800ms after winning it, giving B a wide,
    // deterministic window in which to observe the contention instead of racing on scheduler
    // timing.
    let a = example_command(&binary, &journal_path)
        .env("REDROP_TEST_INIT_HOLD_MS", "800")
        .spawn()
        .expect("spawn process A");

    // Give A a head start so it wins the lock before B ever tries.
    std::thread::sleep(Duration::from_millis(250));

    let b = run(&mut example_command(&binary, &journal_path));
    let a = a.wait_with_output().expect("wait for process A");

    let a_stdout = String::from_utf8_lossy(&a.stdout);
    let a_stderr = String::from_utf8_lossy(&a.stderr);
    let b_stdout = String::from_utf8_lossy(&b.stdout);
    let b_stderr = String::from_utf8_lossy(&b.stderr);

    assert!(
        a.status.success(),
        "process A failed: stdout={a_stdout} stderr={a_stderr}"
    );
    assert!(
        b.status.success(),
        "process B failed: stdout={b_stdout} stderr={b_stderr}"
    );

    assert!(
        a_stdout.contains("RECOVERED 7"),
        "process A should have recovered and run the journaled drop; stdout={a_stdout} stderr={a_stderr}"
    );
    assert!(
        !b_stdout.contains("RECOVERED"),
        "process B should not have run any recovered drop while A was recovering; stdout={b_stdout}"
    );
    assert!(
        b_stderr.contains("already being recovered"),
        "process B should have logged that recovery was already in progress; stderr={b_stderr}"
    );

    assert!(
        !journal_path.exists(),
        "the winning process should have removed the journal file"
    );
    assert!(
        !lock_path.exists(),
        "the winning process should have removed the lock file"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
