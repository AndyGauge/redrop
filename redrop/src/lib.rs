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
#![warn(missing_docs)]

// Lets generated code refer to this crate as `::redrop` even when it's invoked from within
// redrop's own doctests, unit tests, and examples.
extern crate self as redrop;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

pub use redrop_macros::async_drop;

/// Support machinery for `#[async_drop]`-generated code. Not part of the public API: no
/// stability guarantees, and there's normally no reason to call these directly.
#[doc(hidden)]
pub mod __private {
    use std::cell::Cell;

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
}

const DEFAULT_CONCURRENCY_LIMIT: usize = 32;

static CONCURRENCY_LIMIT: AtomicUsize = AtomicUsize::new(DEFAULT_CONCURRENCY_LIMIT);

/// Sets how many collected async drops may run concurrently.
///
/// Takes effect immediately, including for a collector that is already draining: the pump loop
/// re-reads this value on every iteration. Defaults to 32. Panics if `limit` is zero.
pub fn set_concurrency_limit(limit: usize) {
    assert!(limit > 0, "redrop concurrency limit must be greater than zero");
    CONCURRENCY_LIMIT.store(limit, Ordering::Relaxed);
}

fn concurrency_limit() -> usize {
    CONCURRENCY_LIMIT.load(Ordering::Relaxed)
}

struct Collector {
    sender: async_channel::Sender<BoxFuture<'static, ()>>,
    receiver: async_channel::Receiver<BoxFuture<'static, ()>>,
    #[cfg(feature = "tokio")]
    daemon: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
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
        }
    })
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

    if collector.sender.try_send(Box::pin(fut)).is_err() {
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
            continue;
        }

        futures::select_biased! {
            _ = in_flight.select_next_some() => {}
            received = receiver.recv().fuse() => match received {
                Ok(fut) => in_flight.push(fut),
                Err(_) => closed = true,
            },
        }
    }
}

/// Closes redrop's queue and waits for every collected async drop — queued or already running —
/// to finish, respecting the configured concurrency limit while they drain.
///
/// Call this once, as the last thing before your program (or the scope you're using redrop for)
/// exits. Safe to call more than once; later calls resolve immediately once the queue is empty.
/// Any value dropped after `shutdown` has returned will not have its async cleanup run — see
/// [`enqueue`].
pub async fn shutdown() {
    let collector = collector();
    collector.sender.close();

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

        assert_eq!(COMPLETED.load(Ordering::SeqCst), N, "every collected drop should run");
        assert!(
            MAX_CONCURRENT.load(Ordering::SeqCst) <= LIMIT,
            "collector let more than the configured limit run at once"
        );
    }
}
