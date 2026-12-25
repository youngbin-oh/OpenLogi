//! Swipe travel for a gesture control that reports no raw XY.
//!
//! The first-generation MX Master's controls are divertable but cannot report
//! pointer motion over `0x1b04`, so a hold on one of them never moves as far
//! as HID++ can tell. While such a control
//! is held the mouse keeps moving the OS cursor, so the cursor's own travel
//! stands in for the missing raw XY: the session reads the cursor position
//! the host process registered with [`set_pointer_position_source`] and feeds
//! the difference to the same swipe accumulator raw XY feeds.
//!
//! Without a registered source nothing here runs, and such a control keeps
//! its click-only behavior.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::thread;
use std::time::Duration;

use tokio::sync::mpsc;
use tracing::debug;

use super::CapturedInput;
use super::accum::CaptureAccum;

/// Reads the OS cursor position, in any unit that is stable for one hold.
pub type PointerPositionSource = fn() -> Option<(f64, f64)>;

static SOURCE: OnceLock<PointerPositionSource> = OnceLock::new();

/// How often the cursor is read while a control without raw XY is held.
const POLL_INTERVAL: Duration = Duration::from_millis(8);
/// How long the poller sleeps between holds. A press wakes it at once; the
/// timeout only bounds how long it outlives a dropped session.
const IDLE_INTERVAL: Duration = Duration::from_secs(2);

/// Register the process's cursor-position reader. The first registration
/// wins; later ones are ignored.
pub fn set_pointer_position_source(source: PointerPositionSource) {
    let _ = SOURCE.set(source);
}

/// Whether swipe travel can be read from the cursor in this process.
pub(crate) fn available() -> bool {
    SOURCE.get().is_some()
}

/// The cursor position now, when a source is registered and can read it.
pub(super) fn position() -> Option<(f64, f64)> {
    SOURCE.get().and_then(|source| source())
}

/// Stops its poller thread when the report handler that owns it is dropped.
pub(super) struct PointerTravelPoller {
    stop: Arc<AtomicBool>,
    thread: thread::Thread,
}

impl PointerTravelPoller {
    /// Start a poller that feeds cursor travel to `accum` while it reports a
    /// hold that wants it. `None` when no source is registered or the thread
    /// cannot start; the controls then keep their click.
    pub(super) fn spawn(
        accum: &Arc<Mutex<CaptureAccum>>,
        sink: mpsc::UnboundedSender<CapturedInput>,
    ) -> Option<Self> {
        if !available() {
            return None;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let weak = Arc::downgrade(accum);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::Builder::new()
            .name("openlogi-pointer-travel".into())
            .spawn(move || poll(&weak, &sink, &thread_stop))
            .map_err(|error| debug!(%error, "pointer-travel poller did not start"))
            .ok()?;
        Some(Self {
            stop,
            thread: handle.thread().clone(),
        })
    }

    /// Wake the poller: a control's held state may have changed.
    pub(super) fn wake(&self) {
        self.thread.unpark();
    }
}

impl Drop for PointerTravelPoller {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.unpark();
    }
}

fn poll(
    accum: &Weak<Mutex<CaptureAccum>>,
    sink: &mpsc::UnboundedSender<CapturedInput>,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::Relaxed) {
        let Some(accum) = accum.upgrade() else {
            return;
        };
        let holding = {
            let mut acc = accum.lock().unwrap_or_else(PoisonError::into_inner);
            let holding = acc.wants_pointer_travel();
            if holding && let Some(now) = position() {
                acc.on_pointer_position(now, sink);
            }
            holding
        };
        drop(accum);
        if holding {
            thread::sleep(POLL_INTERVAL);
        } else {
            thread::park_timeout(IDLE_INTERVAL);
        }
    }
}
