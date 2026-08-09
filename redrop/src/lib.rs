//! `redrop` closes the "async Drop must implement Drop" gap.
//!
//! Rust's [`Drop::drop`] is synchronous, so a type that owns an async resource (a socket, a
//! database handle, anything that needs `.await` to close cleanly) has no sanctioned way to run
//! that cleanup when it goes out of scope. The usual workarounds — blocking inside `drop`,
//! detaching an unstructured `tokio::spawn`, or requiring callers to remember an explicit
//! `.close().await` — are all easy to get wrong, and none of them account for what happens when
//! *many* such values drop in a burst.
//!
//! redrop gives you a third option: annotate the async cleanup method with
//! [`macro@async_drop`], and the generated synchronous `Drop::drop` hands the cleanup future off
//! to a collector instead of running it in place:
//!
//! ```
//! #[derive(Default)]
//! struct Connection {
//!     open: bool,
//! }
//!
//! #[redrop::async_drop]
//! impl Connection {
//!     async fn async_drop(&mut self) {
//!         // ... self.socket.shutdown().await, etc ...
//!         self.open = false;
//!     }
//! }
//!
//! # fn main() {
//! drop(Connection { open: true }); // queued, not run synchronously
//!
//! // Somewhere before the process exits (end of `main`, end of a request, ...), drain the
//! // queue and wait for every collected drop to actually finish:
//! futures::executor::block_on(redrop::shutdown());
//! # }
//! ```
//!
//! # The load problem
//!
//! A collector that just ran every queued future immediately and unboundedly would trade one
//! problem (drops silently doing nothing) for another (a burst of drops opening thousands of
//! concurrent cleanup tasks and hammering whatever they talk to). redrop's collector instead
//! drains its queue through a bounded-concurrency pump: at most [`set_concurrency_limit`]
//! cleanups run at once, and the rest wait their turn. The limit defaults to 32 and can be
//! changed at any time, including while drops are actively being processed.
//!
//! # Runtime integration
//!
//! By default redrop is runtime-agnostic: nothing runs until you `.await` [`shutdown`] on
//! whatever executor you have. With the `tokio` feature enabled, redrop additionally spawns a
//! background task the first time it gets a chance to (the first [`enqueue`] or [`shutdown`]
//! call made from inside a Tokio runtime) that continuously drains the queue as drops happen,
//! rather than letting them pile up until `shutdown` is called. [`shutdown`] still exists under
//! the `tokio` feature and is still how you guarantee every queued and in-flight cleanup has
//! actually finished before the process exits — call it last.
//!
//! # Observability
//!
//! [`stats`] gives you a snapshot of the collector's current load — how many drops are waiting
//! for a slot, how many are running, and how many have finished in total — [`completed_in_last`]
//! answers "how many finished in the last X ms," and [`average_lag_in_last`] answers "how long is
//! it taking, lately, between something being dropped and its cleanup actually finishing." All
//! three are best-effort: by the time you read the result, reality has already moved on. With the
//! `tokio` feature, [`start_periodic_reporting`] pushes [`stats`] snapshots to a callback of your
//! choice on an interval — [`DEFAULT_REPORTING_INTERVAL`] is 5 seconds — instead of you having to
//! poll for them.
//!
//! # Crash recovery
//!
//! [`shutdown`] waits as long as it takes for every collected drop to finish, which is right for
//! a clean exit but wrong for one under time pressure (a container orchestrator's SIGTERM grace
//! period, say). With the `journal` feature, [`shutdown_with_timeout`] gives up after a deadline
//! instead — [`DEFAULT_JOURNAL_TIMEOUT`] is 5 seconds — and, for any type annotated
//! `#[async_drop(journal)]` (rather than plain `#[async_drop]`), writes whatever's still
//! outstanding to a journal file instead of losing it. Call [`init`] near the top of the next run
//! of the same binary to pick that journal back up and resume those drops. See the [`journal`]
//! module for the full setup.
#![warn(missing_docs)]

// Lets generated code refer to this crate as `::redrop` even when it's invoked from within
// redrop's own doctests, unit tests, and examples.
extern crate self as redrop;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub use redrop_macros::async_drop;

#[cfg(feature = "journal")]
pub mod journal;

#[cfg(feature = "journal")]
pub use journal::init;

/// Support machinery for `#[async_drop]`-generated code. Not part of the public API: no
/// stability guarantees, and there's normally no reason to call these directly.
#[doc(hidden)]
pub mod __private {
    use std::cell::Cell;

    /// Re-exported so `#[async_drop(journal)]`-generated code can name this type without
    /// requiring downstream crates to depend on `futures` directly.
    #[cfg(feature = "journal")]
    pub use futures::future::BoxFuture;

    thread_local! {
        // Set for the duration of `finalize`'s inner, real drop of an already-async-cleaned-up
        // value, so the generated `Drop::drop` can tell that pass apart from the original
        // synchronous drop that diverted the value to the collector in the first place.
        static FINALIZING: Cell<bool> = const { Cell::new(false) };
    }

    /// Whether the current thread is inside [`finalize`]'s real drop of an already-cleaned-up
    /// value. The generated `Drop::drop` checks this to avoid re-diverting it forever.
    pub fn is_finalizing() -> bool {
        FINALIZING.with(|f| f.get())
    }

    /// Drops `value` for real: its `async_drop()` has already run, so this lets the type's
    /// ordinary field-by-field drop glue proceed instead of diverting back into the collector.
    pub fn finalize<T>(value: T) {
        FINALIZING.with(|f| {
            let previous = f.replace(true);
            drop(value);
            f.set(previous);
        });
    }

    /// Wraps a diverted value for the duration of its trip through the collector, guaranteeing
    /// [`finalize`] runs on it exactly once no matter how that trip ends.
    ///
    /// `is_finalizing` alone only protects the case where the collected future runs to
    /// completion: `finalize` sets the flag, drops the value for real, and the generated
    /// `Drop::drop` sees the flag and stands down. But a collected future can also be dropped
    /// *without* completing -- `shutdown_with_timeout` giving up on it, or a runtime tearing down
    /// with it still in flight -- and in that case the flag was never set. The captured value's
    /// `Drop::drop` runs directly, sees `is_finalizing() == false`, and diverts *itself* right
    /// back into the (possibly still-open) collector; if that new future is also abandoned before
    /// running, the cycle repeats, unbounded -- a stack overflow, not a hang.
    ///
    /// `Guard` closes that gap by construction: it's built synchronously in `Drop::drop`, before
    /// the value is ever handed to `enqueue` or captured by an `async move` block, so the value
    /// is never reachable in its "bare" form again. Whether the guard is eventually consumed by
    /// `async_drop()` finishing, or is itself dropped mid-poll (or never polled at all), its own
    /// `Drop` impl is what performs the one and only `finalize` call.
    pub struct Guard<T>(Option<T>);

    impl<T> Guard<T> {
        pub fn new(value: T) -> Self {
            Guard(Some(value))
        }

        pub fn get_mut(&mut self) -> &mut T {
            self.0
                .as_mut()
                .expect("Guard is only emptied by its own Drop impl")
        }
    }

    impl<T> Drop for Guard<T> {
        fn drop(&mut self) {
            if let Some(value) = self.0.take() {
                finalize(value);
            }
        }
    }
}

const DEFAULT_CONCURRENCY_LIMIT: usize = 32;

static CONCURRENCY_LIMIT: AtomicUsize = AtomicUsize::new(DEFAULT_CONCURRENCY_LIMIT);

/// Sets how many collected async drops may run concurrently.
///
/// Takes effect immediately, including for a collector that is already draining: the pump loop
/// re-reads this value on every iteration. Defaults to 32. Panics if `limit` is zero.
pub fn set_concurrency_limit(limit: usize) {
    assert!(
        limit > 0,
        "redrop concurrency limit must be greater than zero"
    );
    CONCURRENCY_LIMIT.store(limit, Ordering::Relaxed);
}

fn concurrency_limit() -> usize {
    CONCURRENCY_LIMIT.load(Ordering::Relaxed)
}

static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);
static COMPLETED_TOTAL: AtomicUsize = AtomicUsize::new(0);

/// One collected drop's progress through the pipeline. Each phase carries forward everything the
/// previous phase knew, adding one more timestamp, so by the time a drop reaches `Finished` it
/// holds the whole timeline: when it was diverted, when it actually started running, and when it
/// finished. That's what lets us report the "lag" between something being dropped and its async
/// cleanup actually being done, instead of just a raw completion count.
enum DropPhase {
    /// Diverted by the generated `Drop::drop`; not yet admitted to run.
    Queued { queued_at: Instant },
    /// Admitted; `async_drop()` is actually executing now.
    Running {
        queued_at: Instant,
        started_at: Instant,
    },
    /// Done. Carries the full timeline for [`record_completion`].
    Finished {
        queued_at: Instant,
        started_at: Instant,
        finished_at: Instant,
    },
}

impl DropPhase {
    fn queued_now() -> Self {
        DropPhase::Queued {
            queued_at: Instant::now(),
        }
    }

    /// Queued -> Running, capturing "now" as when it actually started. Called as the first thing
    /// inside the wrapped future's body, so "now" here really is first-poll time, not enqueue
    /// time -- however long the value sat waiting for a concurrency slot doesn't get folded in.
    fn start(self) -> Self {
        match self {
            DropPhase::Queued { queued_at } => DropPhase::Running {
                queued_at,
                started_at: Instant::now(),
            },
            already_past_queued => already_past_queued,
        }
    }

    /// Running -> Finished, capturing "now" as when `async_drop()` actually returned.
    fn finish(self) -> Self {
        match self {
            DropPhase::Running {
                queued_at,
                started_at,
            } => DropPhase::Finished {
                queued_at,
                started_at,
                finished_at: Instant::now(),
            },
            already_past_running => already_past_running,
        }
    }
}

/// Wraps a collected drop's future so it tracks its own [`DropPhase`] and records the finished
/// timeline, instead of `pump` having to know anything about timing.
fn track(fut: BoxFuture<'static, ()>) -> BoxFuture<'static, ()> {
    let phase = DropPhase::queued_now();
    Box::pin(async move {
        let phase = phase.start();
        fut.await;
        if let DropPhase::Finished {
            queued_at,
            started_at,
            finished_at,
        } = phase.finish()
        {
            record_completion(queued_at, started_at, finished_at);
        }
    })
}

// Bounds how much completion history `completed_in_last`/`average_lag_in_last` can see. A query
// window reaching further back than the current throughput allows for this many entries will
// undercount -- documented on those functions themselves.
const COMPLETION_LOG_CAPACITY: usize = 4096;

struct Completion {
    finished_at: Instant,
    /// Time spent waiting for a concurrency slot before `async_drop()` started.
    queue_wait: Duration,
    /// Time `async_drop()` itself took to run.
    run_duration: Duration,
}

static COMPLETION_LOG: Mutex<VecDeque<Completion>> = Mutex::new(VecDeque::new());

fn record_completion(queued_at: Instant, started_at: Instant, finished_at: Instant) {
    COMPLETED_TOTAL.fetch_add(1, Ordering::Relaxed);
    let completion = Completion {
        finished_at,
        queue_wait: started_at.saturating_duration_since(queued_at),
        run_duration: finished_at.saturating_duration_since(started_at),
    };
    let mut log = COMPLETION_LOG.lock().unwrap();
    log.push_back(completion);
    if log.len() > COMPLETION_LOG_CAPACITY {
        log.pop_front();
    }
}

/// A snapshot of the collector's current load, for observability -- not used internally for any
/// scheduling decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Async drops collected but not yet admitted into the running set, waiting for a free slot
    /// under [`set_concurrency_limit`].
    pub queued: usize,
    /// Async drops currently running.
    pub in_flight: usize,
    /// Total async drops that have finished since the process started.
    pub completed: usize,
}

/// A snapshot of the collector's current load: how many async drops are waiting for a slot, how
/// many are currently running, and how many have finished in total.
///
/// This is best-effort observability, not a guarantee -- by the time you read the returned
/// [`Stats`], reality has already moved on.
pub fn stats() -> Stats {
    let collector = collector();
    Stats {
        queued: collector.receiver.len(),
        in_flight: IN_FLIGHT.load(Ordering::Relaxed),
        completed: COMPLETED_TOTAL.load(Ordering::Relaxed),
    }
}

/// How many async drops finished within the last `window`.
///
/// Useful for eyeballing throughput ("how many drops in the last 500ms") without wiring up a
/// separate metrics pipeline. This is approximate and bounded: redrop only retains the most
/// recent 4096 completion timestamps, so a `window` that reaches back further than sustained
/// throughput allows for that many completions will undercount.
pub fn completed_in_last(window: Duration) -> usize {
    let now = Instant::now();
    let log = COMPLETION_LOG.lock().unwrap();
    log.iter()
        .rev()
        .take_while(|c| now.saturating_duration_since(c.finished_at) <= window)
        .count()
}

/// The average "lag" for drops that finished in the last `window`: the time between a value
/// being dropped (diverted to the collector) and its async cleanup actually finishing --
/// queue wait plus run time. `None` if nothing completed in that window.
///
/// This is the number the collector exists to keep bounded: not whether cleanup runs, but how
/// long it takes to actually happen after something goes out of scope. Subject to the same
/// retained-history bound as [`completed_in_last`].
pub fn average_lag_in_last(window: Duration) -> Option<Duration> {
    let now = Instant::now();
    let log = COMPLETION_LOG.lock().unwrap();
    let (total, count) = log
        .iter()
        .rev()
        .take_while(|c| now.saturating_duration_since(c.finished_at) <= window)
        .fold((Duration::ZERO, 0u32), |(total, count), c| {
            (total + c.queue_wait + c.run_duration, count + 1)
        });
    (count > 0).then(|| total / count)
}

struct Collector {
    sender: async_channel::Sender<BoxFuture<'static, ()>>,
    receiver: async_channel::Receiver<BoxFuture<'static, ()>>,
    #[cfg(feature = "tokio")]
    daemon: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    #[cfg(feature = "tokio")]
    reporter: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

static COLLECTOR: OnceLock<Collector> = OnceLock::new();

fn collector() -> &'static Collector {
    COLLECTOR.get_or_init(|| {
        let (sender, receiver) = async_channel::unbounded();
        Collector {
            sender,
            receiver,
            #[cfg(feature = "tokio")]
            daemon: std::sync::Mutex::new(None),
            #[cfg(feature = "tokio")]
            reporter: std::sync::Mutex::new(None),
        }
    })
}

/// A reasonable default interval for [`start_periodic_reporting`] if you don't have a more
/// specific one in mind.
#[cfg(feature = "tokio")]
pub const DEFAULT_REPORTING_INTERVAL: Duration = Duration::from_secs(5);

/// Starts (or replaces) a background task that calls `report` with a [`stats`] snapshot every
/// `interval`, until [`shutdown`] is called.
///
/// Requires the `tokio` feature and, like `tokio::spawn`, must be called from inside a running
/// Tokio runtime -- unlike the background daemon that drains the queue, this is something you're
/// explicitly asking for, so redrop doesn't try to quietly retry it later the way it does for
/// that daemon; it just spawns.
///
/// Calling this again replaces the previous reporter (stopping it) rather than running both.
/// `report` is a plain synchronous callback -- print a line, increment a metric, whatever your
/// observability setup wants -- called on the reporting task, never overlapping with itself.
#[cfg(feature = "tokio")]
pub fn start_periodic_reporting(interval: Duration, report: impl Fn(Stats) + Send + 'static) {
    let collector = collector();
    let handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            report(stats());
        }
    });
    let mut guard = collector.reporter.lock().unwrap();
    if let Some(old) = guard.replace(handle) {
        old.abort();
    }
}

/// If the `tokio` feature is enabled and we're currently inside a Tokio runtime, makes sure the
/// background daemon that continuously drains the queue is running. Safe to call repeatedly:
/// it's a cheap no-op once the daemon is up, and a harmless no-op if there is still no runtime
/// available yet (the next enqueue, or an eventual [`shutdown`] call, will get another chance).
#[cfg(feature = "tokio")]
fn ensure_daemon(collector: &'static Collector) {
    let mut guard = collector.daemon.lock().unwrap();
    if guard.is_none() {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let receiver = collector.receiver.clone();
            *guard = Some(handle.spawn(pump(receiver)));
        }
    }
}

/// Queues an async cleanup future for redrop's collector to run.
///
/// You normally don't call this directly — [`macro@async_drop`] generates the `Drop::drop` that
/// calls it. It's public so the macro-generated code can reach it and so advanced callers can
/// enqueue arbitrary cleanup work outside of a `Drop` impl if they want the same bounded-load
/// handling.
///
/// If the queue has already been permanently closed by a completed [`shutdown`] call, the
/// future is dropped instead of being run; in debug builds this is reported to stderr, since it
/// means a value was dropped after the program had already declared it was finished awaiting
/// redrop cleanup.
pub fn enqueue<Fut>(fut: Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let collector = collector();

    #[cfg(feature = "tokio")]
    ensure_daemon(collector);

    if collector.sender.try_send(track(Box::pin(fut))).is_err() {
        #[cfg(debug_assertions)]
        eprintln!(
            "redrop: a value was dropped after redrop::shutdown() had already completed; \
             its async_drop() will not run"
        );
    }
}

/// Runs the bounded-concurrency drain loop against `receiver` until the channel is closed and
/// every in-flight future has completed. Used both as the `tokio`-feature background daemon and
/// directly by [`shutdown`] when no daemon is available.
async fn pump(receiver: async_channel::Receiver<BoxFuture<'static, ()>>) {
    let mut in_flight = FuturesUnordered::new();
    let mut closed = false;

    while !closed || !in_flight.is_empty() {
        if closed || in_flight.len() >= concurrency_limit() {
            // Either there's no more new work coming, or we're at capacity: the only way to
            // make progress is to wait for something already running to finish.
            in_flight.select_next_some().await;
            IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
            continue;
        }

        futures::select_biased! {
            _ = in_flight.select_next_some() => {
                IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
            }
            received = receiver.recv().fuse() => match received {
                Ok(fut) => {
                    in_flight.push(fut);
                    IN_FLIGHT.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => closed = true,
            },
        }
    }
}

/// Waits for every collected async drop -- queued or already running -- to finish, respecting
/// the configured concurrency limit while they drain. Shared by [`shutdown`] and (behind the
/// `journal` feature) [`shutdown_with_timeout`], which differ only in what happens *around* this
/// wait, not in how the wait itself works.
async fn drain(collector: &'static Collector) {
    #[cfg(feature = "tokio")]
    {
        let handle = collector.daemon.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = handle.await;
            return;
        }
    }

    pump(collector.receiver.clone()).await;
}

/// Closes redrop's queue and waits for every collected async drop — queued or already running —
/// to finish, respecting the configured concurrency limit while they drain.
///
/// Call this once, as the last thing before your program (or the scope you're using redrop for)
/// exits. Safe to call more than once; later calls resolve immediately once the queue is empty.
/// Any value dropped after `shutdown` has returned will not have its async cleanup run — see
/// [`enqueue`]. Also stops a [`start_periodic_reporting`] reporter, if one is running.
pub async fn shutdown() {
    let collector = collector();
    collector.sender.close();

    #[cfg(feature = "tokio")]
    if let Some(reporter) = collector.reporter.lock().unwrap().take() {
        reporter.abort();
    }

    drain(collector).await;
}

/// A reasonable default for [`shutdown_with_timeout`] if you don't have a more specific deadline
/// in mind.
#[cfg(feature = "journal")]
pub const DEFAULT_JOURNAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Like [`shutdown`], but gives up after `timeout` instead of waiting indefinitely. Whatever's
/// still queued or running for a `#[async_drop(journal)]` type at that point is written to the
/// journal file (see the [`journal`] module) instead of being silently lost, and this function
/// then returns -- it does not touch the process itself, and does not wait any further. Anything
/// left running in the background (e.g. the `tokio` feature's daemon) keeps going on its own;
/// this function just stops waiting for it.
///
/// Values dropped through plain `#[async_drop]` (not `#[async_drop(journal)]`) can't be
/// journaled — there's no serializable snapshot to write — so if any are still outstanding when
/// `timeout` elapses, they're simply lost, the same as an abandoned unstructured `tokio::spawn`
/// would be. The line this prints to stderr on timeout says how many of each.
///
/// Closes redrop's queue permanently, exactly like [`shutdown`] — don't call this and then expect
/// to enqueue more drops in the same process afterwards. Uses a plain OS thread to track the
/// deadline, so — like the rest of redrop without the `tokio` feature — it doesn't require an
/// async runtime to be available just to time out.
#[cfg(feature = "journal")]
pub async fn shutdown_with_timeout(timeout: Duration) {
    let collector = collector();
    collector.sender.close();

    #[cfg(feature = "tokio")]
    if let Some(reporter) = collector.reporter.lock().unwrap().take() {
        reporter.abort();
    }

    let (deadline_tx, deadline_rx) = async_channel::bounded::<()>(1);
    std::thread::spawn(move || {
        std::thread::sleep(timeout);
        let _ = deadline_tx.try_send(());
    });

    futures::select_biased! {
        _ = drain(collector).fuse() => {}
        _ = deadline_rx.recv().fuse() => {
            journal::write_on_timeout();
        }
    }
}

// The collector is a process-wide singleton (`static COLLECTOR: OnceLock<Collector>`), and
// `shutdown()` permanently closes it, so this module intentionally keeps everything to a single
// end-to-end test rather than several small ones that would fight over shared global state.
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::task::Poll;

    async fn yield_now() {
        let mut yielded = false;
        futures::future::poll_fn(move |cx| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await
    }

    #[test]
    fn collects_and_bounds_concurrent_async_drops() {
        static COMPLETED: AtomicUsize = AtomicUsize::new(0);
        static CONCURRENT: AtomicUsize = AtomicUsize::new(0);
        static MAX_CONCURRENT: AtomicUsize = AtomicUsize::new(0);

        #[derive(Default)]
        struct Widget;

        #[async_drop]
        impl Widget {
            async fn async_drop(&mut self) {
                let now = CONCURRENT.fetch_add(1, Ordering::SeqCst) + 1;
                MAX_CONCURRENT.fetch_max(now, Ordering::SeqCst);
                for _ in 0..4 {
                    yield_now().await;
                }
                CONCURRENT.fetch_sub(1, Ordering::SeqCst);
                COMPLETED.fetch_add(1, Ordering::SeqCst);
            }
        }

        const LIMIT: usize = 4;
        set_concurrency_limit(LIMIT);

        const N: usize = 50;
        for _ in 0..N {
            drop(Widget);
        }

        futures::executor::block_on(shutdown());

        assert_eq!(
            COMPLETED.load(Ordering::SeqCst),
            N,
            "every collected drop should run"
        );
        assert!(
            MAX_CONCURRENT.load(Ordering::SeqCst) <= LIMIT,
            "collector let more than the configured limit run at once"
        );

        let after = stats();
        assert_eq!(
            after.queued, 0,
            "nothing should still be waiting for a slot"
        );
        assert_eq!(after.in_flight, 0, "nothing should still be running");
        assert_eq!(
            after.completed, N,
            "stats().completed should match what actually ran"
        );

        assert_eq!(
            completed_in_last(Duration::from_secs(60)),
            N,
            "a generous window should see every completion that just happened"
        );
        assert!(
            average_lag_in_last(Duration::from_secs(60)).is_some(),
            "there was clearly load in the last minute"
        );

        // Give real wall-clock time a chance to move past the completions we just recorded, then
        // confirm a narrow window correctly excludes them instead of always reporting everything.
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(
            completed_in_last(Duration::from_millis(1)),
            0,
            "completions from 50ms ago shouldn't count in a 1ms window"
        );
        assert_eq!(
            average_lag_in_last(Duration::from_millis(1)),
            None,
            "no completions in a 1ms window means no average to report"
        );
    }
}
