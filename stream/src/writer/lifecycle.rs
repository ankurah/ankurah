//! Writer ownership and cancellation. Sealing must work synchronously even
//! when an entity handle is blocked on I/O with the state lock held.
//!
//! A normal finish goes from OPEN through CLOSING to CLOSED. A failed write
//! leaves the sink in FAILED for finish to return. Dropping an open writer
//! closes it. Dropping a pending finish cancels it and gives up the sink.
use super::{Shared, State, Writer};
use crate::Error;
use futures::lock::MutexGuard;
use std::sync::atomic::{AtomicU8, Ordering};

const OPEN: u8 = 0;
const CLOSING: u8 = 1;
const CLOSED: u8 = 2;
const FAILED: u8 = 3;
const CANCELLED: u8 = 4;

impl<S> Drop for Writer<S> {
    fn drop(&mut self) {
        let shared = &self.shared;
        match shared.lifecycle.compare_exchange(OPEN, CLOSED, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => {}
            Err(CLOSED) => return, // finish returned the sink
            Err(_) => shared.lifecycle.store(CANCELLED, Ordering::SeqCst),
        }
        shared.release_sink();
    }
}

impl<S> Shared<S> {
    pub(super) fn seal(&self) {
        // A write may already have failed. Preserve that error for finish().
        let _ = self.lifecycle.compare_exchange(OPEN, CLOSING, Ordering::SeqCst, Ordering::SeqCst);
    }

    pub(super) fn failed(&self) -> bool { self.lifecycle.load(Ordering::SeqCst) == FAILED }

    pub(super) fn finished(&self, success: bool) { self.lifecycle.store(if success { CLOSED } else { FAILED }, Ordering::SeqCst); }

    // If an accepted write is in flight its guard performs the cleanup.
    fn release_sink(&self) {
        let sink = self.state.try_lock().and_then(|mut state| state.sink.take());
        drop(sink);
    }

    pub(super) async fn lock(&self) -> StateGuard<'_, S> { StateGuard { shared: self, guard: Some(self.state.lock().await) } }
    pub(super) fn try_lock(&self) -> Option<StateGuard<'_, S>> {
        self.state.try_lock().map(|guard| StateGuard { shared: self, guard: Some(guard) })
    }
    pub(super) fn require_open(&self) -> Result<(), Error> {
        match self.lifecycle.load(Ordering::SeqCst) {
            OPEN => Ok(()),
            FAILED | CANCELLED => Err(Error::Failed),
            _ => Err(Error::Closed),
        }
    }
}
// Release first, then check cancellation: a finish canceled during lock handoff must
// either acquire the lock itself or leave cleanup to the next holder of this guard.
pub(super) struct StateGuard<'a, S> {
    shared: &'a Shared<S>,
    guard: Option<MutexGuard<'a, State<S>>>,
}
impl<S> std::ops::Deref for StateGuard<'_, S> {
    type Target = State<S>;
    fn deref(&self) -> &Self::Target { self.guard.as_deref().expect("guard is held until drop") }
}
impl<S> std::ops::DerefMut for StateGuard<'_, S> {
    fn deref_mut(&mut self) -> &mut Self::Target { self.guard.as_deref_mut().expect("guard is held until drop") }
}
impl<S> Drop for StateGuard<'_, S> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if matches!(self.shared.lifecycle.load(Ordering::SeqCst), CANCELLED | CLOSED) {
            self.shared.release_sink();
        }
    }
}
pub(super) struct Accepted<'a> {
    lifecycle: &'a AtomicU8,
    complete: bool,
}
impl<'a> Accepted<'a> {
    pub(super) fn new(lifecycle: &'a AtomicU8) -> Self { Self { lifecycle, complete: false } }
    pub(super) fn complete(&mut self) { self.complete = true; }
}
impl Drop for Accepted<'_> {
    fn drop(&mut self) {
        if !self.complete {
            // Never overwrite abandonment: the guard still has to release the sink.
            if self.lifecycle.compare_exchange(OPEN, FAILED, Ordering::SeqCst, Ordering::SeqCst).is_err() {
                let _ = self.lifecycle.compare_exchange(CLOSING, FAILED, Ordering::SeqCst, Ordering::SeqCst);
            }
        }
    }
}
