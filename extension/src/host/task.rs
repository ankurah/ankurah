//! Asynchronous tasks use the same step ABI with an isolated execution
//! instance. A capability here exists only for the lifetime of this task.
use super::{fresh, Binding, Caller, Edge, Registry};
use crate::{
    guest::{Request, Step},
    wire::MAX_MESSAGE,
    Error, Result,
};
use futures::{
    channel::oneshot,
    future::{BoxFuture, Shared},
    FutureExt,
};

pub(super) struct Grant {
    pub target: Binding,
    pub revision: u64,
    // Dropping the sender wakes pending work on revoke, regrant or retirement.
    _alive: oneshot::Sender<()>,
    revoked: Shared<BoxFuture<'static, ()>>,
}
impl Grant {
    pub fn new(target: Binding) -> Self {
        let (alive, closed) = oneshot::channel();
        Self { target, revision: fresh(), _alive: alive, revoked: closed.map(|_| ()).boxed().shared() }
    }
    pub fn matches(&self, binding: Binding, revision: u64) -> bool { self.target == binding && self.revision == revision }
}

/// The embedding host chooses the granted services for a single task. Map
/// approved slots to typed calls. Reject every other slot. Retain query and
/// subscription guards here, so dropping the task releases the resources.
pub trait TaskServices: Send {
    fn call(&mut self, slot: u32, input: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>>>;
}

impl Registry {
    /// Run one isolated guest future. The caller owns cancellation, timeout
    /// and the service budget. No handler or registry lock spans an await.
    pub async fn invoke_task(
        &self,
        slot: u32,
        binding: Binding,
        input: Vec<u8>,
        mut services: impl TaskServices,
        max_calls: usize,
    ) -> Result<Vec<u8>> {
        let edge = Edge(Caller::Host, slot);
        let (bound, create, revision, revoked) = {
            let c = self.catalog.read().unwrap();
            let grant = c.edges.get(&edge).ok_or(Error::Denied)?;
            if grant.target != binding {
                return Err(Error::Stale);
            }
            let bound = c.bindings.get(&binding).ok_or(Error::Missing)?;
            let create = c.providers.get(&bound.installation).ok_or(Error::Missing)?.create.clone();
            (bound.clone(), create, grant.revision, grant.revoked.clone())
        };
        let current = || {
            if self.catalog.read().unwrap().edges.get(&edge).is_some_and(|g| g.matches(binding, revision)) {
                Ok(())
            } else {
                Err(Error::Stale)
            }
        };
        bound.verb.arguments.check(&input)?;
        let mut handler = create()?;
        let mut response = input;
        let mut resume = None;
        let mut remaining = max_calls;
        loop {
            current()?;
            let step = handler(Request {
                kind: bound.kind,
                verb: bound.verb.id,
                config: &bound.config,
                input: &response,
                resume: resume.as_deref(),
            })?;
            current()?;
            match step {
                Step::Return(reply) => {
                    bound.verb.returns.check(&reply)?;
                    current()?;
                    return Ok(reply);
                }
                Step::Call { slot, input, state } => {
                    remaining = remaining.checked_sub(1).ok_or(Error::Budget)?;
                    if input.len() > MAX_MESSAGE || state.len() > MAX_MESSAGE {
                        return Err(Error::Budget);
                    }
                    response = futures::select_biased! {
                        _=revoked.clone().fuse()=>return Err(Error::Stale),
                        answer=services.call(slot,input).fuse()=>answer?,
                    };
                    if response.len() > MAX_MESSAGE {
                        return Err(Error::Budget);
                    }
                    resume = Some(state);
                }
            }
        }
    }
}
