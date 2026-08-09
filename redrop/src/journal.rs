//! Crash-recovery journal: when [`crate::shutdown_with_timeout`] gives up waiting for a drop
//! that hasn't finished yet, its pre-drop value is serialized to disk here instead of being
//! silently lost, so a later run of the same binary can pick it back up via [`init`].
//!
//! Only types dropped through `#[redrop::async_drop(journal)]` participate: journaling needs a
//! `T: Serialize + DeserializeOwned` snapshot of the value taken at drop time, which plain
//! `#[redrop::async_drop]` doesn't provide (and typically can't -- most async resources, like an
//! open socket, aren't meaningfully serializable in the first place).
//!
//! # Setup
//!
//! Register every journaled type once, then call [`init`] -- both near the top of `main`, before
//! anything drops:
//!
//! ```ignore
//! redrop::journal::register::<Connection>();
//! redrop::init();
//! ```
//!
//! # Concurrent recovery
//!
//! [`init`] is safe to call from more than one process pointed at the same journal file (e.g. two
//! instances of the same binary restarting around the same time after a shared crash). It first
//! creates a lock file next to the journal (`<path>.lock`) containing its own pid, using an
//! atomic create-if-absent so only one process can win it. A process that loses the race checks
//! whether the pid in the existing lock file is still alive: if so, it logs that fact and returns
//! without touching the journal at all, leaving recovery entirely to whichever process is already
//! doing it; if the recorded process is gone (a lock left behind by a process that crashed again
//! mid-recovery), it reclaims the lock and proceeds itself. The winning process removes both the
//! lock file and the journal file once recovery finishes.
//!
//! # Caveats
//!
//! The journal is a same-binary, best-effort mechanism, not a durable interchange format:
//! entries are keyed by [`std::any::type_name`], which isn't guaranteed stable across Rust
//! compiler versions or even separate builds of the same source. Don't expect a journal written
//! by one binary to be readable by a different one -- it's meant to survive a crash-and-restart
//! of the *same* deployed binary, not to outlive it.

use crate::__private::BoxFuture;
use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Implemented for you by `#[redrop::async_drop(journal)]` -- not meant to be implemented by
/// hand. Lets the journal serialize a snapshot of a value at drop time and, on recovery, run its
/// `async_drop` generically, without redrop needing to know the concrete type at the call site
/// that reads the journal back.
pub trait Journaled: Send + 'static {
    /// Identifies this type in the journal file. The macro implements this as
    /// [`std::any::type_name::<Self>()`] -- see the module docs for why that's same-binary-only.
    fn type_tag() -> &'static str;

    /// Runs this value's `async_drop`, exactly as the generated `Drop::drop` would have.
    fn run(self) -> BoxFuture<'static, ()>;
}

/// One pending drop's serialized snapshot: kept in memory for as long as its cleanup hasn't been
/// confirmed finished, and written to disk verbatim if [`crate::shutdown_with_timeout`] gives up
/// before that happens.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Record {
    type_tag: String,
    payload: Vec<u8>,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(0);
static OUTSTANDING: Mutex<Option<HashMap<u64, Record>>> = Mutex::new(None);

type Decoder = fn(&[u8]) -> Option<BoxFuture<'static, ()>>;
static REGISTRY: Mutex<Option<HashMap<&'static str, Decoder>>> = Mutex::new(None);

static PATH: Mutex<Option<PathBuf>> = Mutex::new(None);

fn default_path() -> PathBuf {
    PathBuf::from("redrop.journal")
}

/// Sets where the journal file is read from and written to. Defaults to `./redrop.journal`.
/// Takes effect immediately, for both future writes and the next [`init`] call.
pub fn set_path(path: impl Into<PathBuf>) {
    *PATH.lock().unwrap() = Some(path.into());
}

fn path() -> PathBuf {
    PATH.lock().unwrap().clone().unwrap_or_else(default_path)
}

/// Registers `T` so a journal entry left behind by an earlier run of this binary can be decoded
/// and re-dropped by [`init`]. Call once per journaled type, before `init()`; the order relative
/// to other `register` calls doesn't matter.
pub fn register<T>()
where
    T: Journaled + DeserializeOwned,
{
    fn decode<T: Journaled + DeserializeOwned>(bytes: &[u8]) -> Option<BoxFuture<'static, ()>> {
        serde_json::from_slice::<T>(bytes).ok().map(Journaled::run)
    }

    REGISTRY
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .insert(T::type_tag(), decode::<T>);
}

/// Serializes a snapshot of `value` and remembers it under a fresh id, so that if
/// [`crate::shutdown_with_timeout`] gives up before [`untrack`] is called for this id, the
/// snapshot -- not the (possibly half-run) live future -- is what gets written to disk. Returns
/// the id even if serialization fails (in which case this drop simply can't be journaled, same
/// as a type that was never `#[async_drop(journal)]` in the first place).
fn track<T>(value: &T) -> u64
where
    T: Journaled + Serialize,
{
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    if let Ok(payload) = serde_json::to_vec(value) {
        let record = Record {
            type_tag: T::type_tag().to_string(),
            payload,
        };
        OUTSTANDING
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(id, record);
    }
    id
}

/// Marks `id` (from [`track`]) as no longer needing to be journaled -- its `async_drop` finished
/// normally. Fine to call with an id that was never tracked (e.g. serialization failed) or has
/// already been removed.
fn untrack(id: u64) {
    if let Some(map) = OUTSTANDING.lock().unwrap().as_mut() {
        map.remove(&id);
    }
}

/// Runs `value`'s `async_drop` under journal tracking: enqueues it exactly like plain
/// `#[async_drop]` does, but wrapped so a serialized snapshot survives (via [`track`]) for
/// [`crate::shutdown_with_timeout`] to journal if it gives up before this finishes. Called by
/// `#[async_drop(journal)]`-generated code; not meant to be called directly.
#[doc(hidden)]
pub fn enqueue_tracked<T>(value: T)
where
    T: Journaled + Serialize,
{
    let id = track(&value);
    // `run()` is called here, synchronously, rather than inside the `async move` block below --
    // it's what constructs `value`'s `Guard` (see that type's docs), and that has to happen
    // before `value` is ever captured by a future that might be dropped without being polled.
    let fut = value.run();
    crate::enqueue(async move {
        fut.await;
        untrack(id);
    });
}

fn outstanding_snapshot() -> Vec<Record> {
    OUTSTANDING
        .lock()
        .unwrap()
        .as_ref()
        .map(|m| m.values().cloned().collect())
        .unwrap_or_default()
}

fn write(records: &[Record]) -> io::Result<PathBuf> {
    let path = path();
    let bytes =
        serde_json::to_vec(records).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    std::fs::write(&path, bytes)?;
    Ok(path)
}

fn read() -> io::Result<Option<Vec<Record>>> {
    match std::fs::read(path()) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn clear() -> io::Result<()> {
    match std::fs::remove_file(path()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn lock_path() -> PathBuf {
    let mut path = path().into_os_string();
    path.push(".lock");
    PathBuf::from(path)
}

/// Held for the duration of [`init`]'s recovery work; removes the lock file on drop, including
/// on early return, so a panicking or short-circuiting `init` doesn't leave a stale lock behind
/// in the same process that created it.
struct LockGuard {
    path: PathBuf,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Whether `pid` names a process that's still running. Best-effort: on any platform other than
/// Unix, or if the check itself fails in an inconclusive way, this errs toward "yes" (treats the
/// lock as live) so a running recovery is never mistaken for a stale one and double-run.
#[cfg(unix)]
fn process_is_alive(pid: u32) -> bool {
    // Signal 0 sends nothing; it only checks whether we're allowed to signal `pid`, which is
    // true iff the process exists (and we have permission -- in practice always true here, since
    // the lock file was written by another instance of the same binary running as the same
    // user).
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(not(unix))]
fn process_is_alive(_pid: u32) -> bool {
    true
}

/// Tries to atomically claim the journal lock. `Ok` means we own it and [`init`] should proceed;
/// `Err` means another live process already does, and `init` should back off entirely.
fn try_acquire_lock() -> Result<LockGuard, ()> {
    use std::fs::OpenOptions;
    use std::io::Write;

    let lock_path = lock_path();

    // Bounded, not infinite: a stale lock only ever needs reclaiming once, so more than a
    // handful of retries means something other than ordinary contention is going on (e.g.
    // permission errors), and we should stop hammering the filesystem and just give up.
    for _ in 0..8 {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
        {
            Ok(mut file) => {
                let _ = write!(file, "{}", std::process::id());
                return Ok(LockGuard { path: lock_path });
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let holder_pid = std::fs::read_to_string(&lock_path)
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok());
                match holder_pid {
                    Some(pid) if process_is_alive(pid) => {
                        eprintln!(
                            "redrop: journal at {} is already being recovered by process {pid}; \
                             skipping",
                            path().display()
                        );
                        return Err(());
                    }
                    _ => {
                        // Either the lock is stale (its process is gone) or unreadable/malformed
                        // -- either way, no live owner. Reclaim it and try the create again.
                        let _ = std::fs::remove_file(&lock_path);
                    }
                }
            }
            Err(e) => {
                eprintln!(
                    "redrop: failed to create journal lock at {}: {e}",
                    lock_path.display()
                );
                return Err(());
            }
        }
    }

    eprintln!(
        "redrop: could not acquire the journal lock at {} after repeated attempts; skipping",
        lock_path.display()
    );
    Err(())
}

/// Called by [`crate::shutdown_with_timeout`] when its deadline elapses. Writes whatever's
/// currently tracked (see [`track`]) to the journal file, and logs a line to stderr naming how
/// many drops were written versus how many were still outstanding but couldn't be (because their
/// type isn't `#[async_drop(journal)]`).
pub(crate) fn write_on_timeout() {
    let records = outstanding_snapshot();
    let journaled = records.len();
    let stats = crate::stats();
    let unjournaled = (stats.queued + stats.in_flight).saturating_sub(journaled);

    if journaled == 0 && unjournaled == 0 {
        return;
    }

    if journaled == 0 {
        eprintln!(
            "redrop: shutdown_with_timeout gave up with {unjournaled} pending async drop(s) \
             still outstanding; none could be journaled (not #[async_drop(journal)])"
        );
        return;
    }

    let suffix = if unjournaled > 0 {
        format!(", plus {unjournaled} more that couldn't be journaled (not #[async_drop(journal)])")
    } else {
        String::new()
    };
    match write(&records) {
        Ok(path) => eprintln!(
            "redrop: shutdown_with_timeout gave up with {journaled} pending async drop(s) \
             written to the journal at {}{suffix}",
            path.display()
        ),
        Err(e) => eprintln!("redrop: shutdown_with_timeout failed to write the journal: {e}"),
    }
}

/// Reads and clears the journal file at [`set_path`] (or `./redrop.journal` by default),
/// re-enqueuing every entry whose type was [`register`]ed. Call once, near the top of `main`,
/// after registering every journaled type you use and before anything else touches redrop.
///
/// Safe to call with no journal file present (does nothing), and safe to call concurrently from
/// more than one process pointed at the same journal -- see the module docs' "Concurrent
/// recovery" section for how that's arbitrated. Logs a line to stderr naming how many entries
/// were found and how many were successfully recovered, if that count is nonzero -- an entry
/// fails to recover if its type was never [`register`]ed, or if the file predates a
/// since-changed type shape.
pub fn init() {
    let Ok(_lock) = try_acquire_lock() else {
        return;
    };

    // Test-only seam: lets the `journal_race` integration test force a wide, deterministic
    // window between winning the lock and finishing recovery, so a second process's contention
    // check is exercised reliably instead of depending on scheduler timing. No effect unless
    // this exact environment variable is set, which nothing in this crate ever does itself.
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("REDROP_TEST_INIT_HOLD_MS")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        std::thread::sleep(Duration::from_millis(ms));
    }

    let records = match read() {
        Ok(Some(records)) => records,
        Ok(None) => return,
        Err(e) => {
            eprintln!(
                "redrop: failed to read journal at {}: {e}",
                path().display()
            );
            return;
        }
    };

    if records.is_empty() {
        let _ = clear();
        return;
    }

    let total = records.len();
    let mut recovered = 0usize;
    {
        let registry = REGISTRY.lock().unwrap();
        for record in &records {
            let Some(decoder) = registry
                .as_ref()
                .and_then(|r| r.get(record.type_tag.as_str()))
            else {
                continue;
            };
            let Some(fut) = decoder(&record.payload) else {
                continue;
            };
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            OUTSTANDING
                .lock()
                .unwrap()
                .get_or_insert_with(HashMap::new)
                .insert(id, record.clone());
            crate::enqueue(async move {
                fut.await;
                untrack(id);
            });
            recovered += 1;
        }
    }

    eprintln!(
        "redrop: recovered {recovered} of {total} pending async drop(s) from the journal at {}",
        path().display()
    );

    if let Err(e) = clear() {
        eprintln!("redrop: recovered the journal but failed to remove it: {e}");
    }
}
