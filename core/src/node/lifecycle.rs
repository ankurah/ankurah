//! Admission and draining for a Node's terminal lifecycle.

use ankurah_signals::{Mut, Read, Wait};
use futures::{
    channel::oneshot,
    future::{BoxFuture, Shared},
    FutureExt,
};
use std::{
    future::Future,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

use super::NodeState;
use crate::error::{MutationError, NodeHaltReason};

#[derive(Clone)]
pub(crate) struct NodeLifecycle(Arc<Inner>);

struct Inner {
    state: Mut<NodeState>,
    admission: Mutex<Admission>,
    drained: Notify,
    reset: Mutex<Option<ResetAttempt>>,
}

#[derive(Default)]
struct Admission {
    halted: Option<NodeHaltReason>,
    active: usize,
}

type ResetAttempt = Shared<BoxFuture<'static, Result<(), Arc<MutationError>>>>;

fn start_reset(reset: impl Future<Output = Result<(), MutationError>> + Send + 'static) -> ResetAttempt {
    let (done, completion) = oneshot::channel();
    crate::task::spawn(async move {
        let _ = done.send(reset.await.map_err(Arc::new));
    });
    // A worker that exits without reporting a result must also wake every waiter.
    completion
        .map(|result| result.unwrap_or_else(|_| Err(Arc::new(MutationError::FailedStep("reset", "worker stopped".into())))))
        .boxed()
        .shared()
}

/// Keeps reset behind admitted local work and its publication.
/// Engines separately fence native work that survives cancellation of its caller.
pub(crate) struct LifecycleGuard(NodeLifecycle);

impl NodeLifecycle {
    pub(super) fn new() -> Self {
        Self(Arc::new(Inner {
            state: Mut::new(NodeState::Startup),
            admission: Mutex::new(Admission::default()),
            drained: Notify::new(),
            reset: Mutex::new(None),
        }))
    }

    pub(crate) fn state(&self) -> Read<NodeState> { self.0.state.read() }

    pub(crate) fn check_not_halted(&self) -> Result<(), NodeHaltReason> {
        self.0.admission.lock().unwrap().halted.clone().map_or(Ok(()), Err)
    }

    /// Fail if the node has halted. Otherwise, the returned guard prevents reset
    /// from wiping storage until the guard is dropped.
    pub(crate) fn guard(&self) -> Result<LifecycleGuard, NodeHaltReason> {
        let mut admission = self.0.admission.lock().unwrap();
        if let Some(reason) = &admission.halted {
            return Err(reason.clone());
        }
        admission.active += 1;
        Ok(LifecycleGuard(self.clone()))
    }

    /// Halt wakes the task so its next poll cancels the work without waiting for a peer.
    /// Dropping the future also releases its guard.
    pub(crate) fn cancel_on_halt<'a, T: 'a, E: From<NodeHaltReason> + 'a>(
        &'a self,
        work: impl Future<Output = Result<T, E>> + Send + 'a,
    ) -> BoxFuture<'a, Result<T, E>> {
        // Box before constructing the wrapper: nested operations otherwise
        // embed their entire work future at every cancellation boundary.
        let work: BoxFuture<'a, Result<T, E>> = Box::pin(work);
        Box::pin(async move {
            let _guard = self.guard()?;
            tokio::select! {
                biased;
                reason = self.wait_halted() => Err(reason.into()),
                result = work => result,
            }
        })
    }

    pub(crate) async fn wait_halted(&self) -> NodeHaltReason { self.state().wait_for(|state| state.halt_reason().cloned()).await }

    pub(crate) fn halt(&self, reason: NodeHaltReason) -> NodeHaltReason {
        let reason = {
            let mut admission = self.0.admission.lock().unwrap();
            admission.halted.get_or_insert(reason).clone()
        };
        self.0.state.set(NodeState::Halted(reason.clone()));
        reason
    }

    pub(super) fn mark_running(&self) {
        self.0.state.update(|state| {
            if matches!(state, NodeState::Startup) {
                *state = NodeState::Running;
            }
        });
    }

    pub(super) async fn drain(&self) {
        loop {
            let drained = self.0.drained.notified();
            if self.0.admission.lock().unwrap().active == 0 {
                return;
            }
            drained.await;
        }
    }

    /// Run one reset independently of its callers. Share a pending or successful attempt,
    /// and allow the next caller to retry a failed one.
    pub(super) async fn run_reset(
        &self,
        reset: impl Future<Output = Result<(), MutationError>> + Send + 'static,
    ) -> Result<(), Arc<MutationError>> {
        let completion = {
            let mut attempt = self.0.reset.lock().unwrap();
            // The worker may have finished after all previous waiters were dropped.
            if matches!(attempt.clone().and_then(FutureExt::now_or_never), Some(Err(_))) {
                *attempt = None;
            }
            attempt.get_or_insert_with(|| start_reset(reset)).clone()
        };
        completion.await
    }
}

impl Drop for LifecycleGuard {
    fn drop(&mut self) {
        let mut admission = self.0 .0.admission.lock().unwrap();
        admission.active -= 1;
        if admission.active == 0 {
            self.0 .0.drained.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn halt_closes_admission_and_drain_waits_for_existing_work() {
        let lifecycle = NodeLifecycle::new();
        let guard = lifecycle.guard().unwrap();
        lifecycle.halt(NodeHaltReason::Reset);
        assert!(matches!(lifecycle.guard(), Err(NodeHaltReason::Reset)));
        assert!(lifecycle.drain().now_or_never().is_none());
        drop(guard);
        lifecycle.drain().await;
        lifecycle.mark_running();
        assert_eq!(lifecycle.state().value(), NodeState::Halted(NodeHaltReason::Reset));
    }

    #[tokio::test]
    async fn halt_cancels_suspended_work_before_drain() {
        let lifecycle = NodeLifecycle::new();
        let work = lifecycle.cancel_on_halt::<(), NodeHaltReason>(std::future::pending());
        tokio::pin!(work);
        assert!(work.as_mut().now_or_never().is_none());
        lifecycle.halt(NodeHaltReason::Reset);
        assert_eq!(work.await, Err(NodeHaltReason::Reset));
        lifecycle.drain().await;
    }

    #[tokio::test]
    async fn dropping_suspended_work_releases_the_guard_without_another_poll() {
        let lifecycle = NodeLifecycle::new();
        let mut work = lifecycle.cancel_on_halt::<(), NodeHaltReason>(std::future::pending());
        assert!(work.as_mut().now_or_never().is_none());
        lifecycle.halt(NodeHaltReason::Reset);
        assert!(lifecycle.drain().now_or_never().is_none());
        drop(work);
        assert!(lifecycle.drain().now_or_never().is_some());
    }
}

#[cfg(test)]
mod reset_tests {
    use super::*;
    use crate::{node::Node, policy::PermissiveAgent, test_utils::TestStorage};
    use std::sync::atomic::Ordering;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn a_lost_reset_worker_releases_waiters_and_allows_retry() {
        let lifecycle = NodeLifecycle::new();
        let attempt = lifecycle.run_reset(async { panic!("reset worker stopped") });
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), attempt).await.unwrap();
        assert!(result.is_err());
        lifecycle.run_reset(async { Ok(()) }).await.unwrap();
    }

    #[tokio::test]
    async fn callers_share_reset_and_cancelling_a_waiter_does_not_cancel_the_wipe() {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        node.wait_ready().await.unwrap();
        let old_id = node.id();
        let (entered, entered_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *storage.hold_reset.lock().unwrap() = Some((entered, release_rx));
        let first = {
            let node = node.clone();
            tokio::spawn(async move { node.reset().await })
        };
        entered_rx.await.unwrap();
        let second = node.reset();
        tokio::pin!(second);
        assert!(second.as_mut().now_or_never().is_none());
        first.abort();
        release.send(()).unwrap();
        second.await.unwrap();
        assert_eq!(storage.reset_count(), 1);
        let fresh = Node::new_durable(storage.clone(), PermissiveAgent::new());
        fresh.wait_ready().await.unwrap();
        assert_ne!(fresh.id(), old_id);
        node.reset().await.unwrap();
        // Idempotence includes not wiping a successor's newly stored key.
        assert_eq!(Node::new_durable(fresh.storage.clone(), PermissiveAgent::new()).wait_id().await.unwrap(), fresh.id().unwrap());
        assert_eq!(storage.reset_count(), 1);
    }

    #[tokio::test]
    async fn failed_reset_keeps_the_node_terminal_and_can_be_retried() {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        node.wait_ready().await.unwrap();
        let old_id = node.id();
        storage.fail_reset.store(true, Ordering::SeqCst);
        assert!(matches!(*node.reset().await.unwrap_err(), MutationError::WriteConflict));
        assert_eq!(node.state().value(), NodeState::Halted(NodeHaltReason::Reset));
        assert_eq!(storage.reset_count(), 0);
        node.reset().await.unwrap();
        assert_eq!(storage.reset_count(), 1);
        assert_ne!(Some(Node::new_durable(storage, PermissiveAgent::new()).wait_id().await.unwrap()), old_id);
    }

    #[tokio::test]
    async fn reset_during_key_lookup_cancels_the_lookup_before_installing_a_key() {
        let storage = Arc::new(TestStorage::default());
        let (entered, entered_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *storage.hold_map_write.lock().unwrap() = Some((entered, release_rx));
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        entered_rx.await.unwrap();
        node.reset().await.unwrap();
        assert_eq!(node.id(), None);
        assert!(release.send(()).is_err(), "reset cancelled the old lookup");
        assert_eq!(node.wait_id().await, Err(NodeHaltReason::Reset));
        Node::new_durable(storage, PermissiveAgent::new()).wait_ready().await.unwrap();
    }
}
