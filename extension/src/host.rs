//! A local registry. Installation, binding a verb and authorizing an edge are separate steps.
//! Each host slot is an explicit capability. Guests never choose the identity of their caller.
mod task;
pub use task::TaskServices;

use crate::{
    guest::{Request, Step},
    package::Release,
    wire::MAX_MESSAGE,
    Description, EntityId, Error, Result, Verb,
};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Installation(u64);
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Binding(u64);

fn fresh() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1)).expect("local ID exhaustion")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Native,
    Wasm(Release),
}

/// A request to bind ONE verb in ONE local context. The host owns the context identity
/// (e.g. peer + actor or view + selection) and passes only approved configuration.
pub struct Selection<'a> {
    pub kind: EntityId,
    pub expected: &'a Verb,
    pub instance: Option<EntityId>,
    pub pin: Option<Release>,
    pub scope: EntityId,
    pub config: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Caller {
    Host,
    Extension(Binding),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Edge(Caller, u32);

type Handler = Box<dyn FnMut(Request<'_>) -> Result<Step> + Send>;
pub(crate) type Factory = Arc<dyn Fn() -> Result<Handler> + Send + Sync>;
struct Provider {
    description: Description,
    source: Source,
    create: Factory,
}
impl Provider {
    fn matches(&self, selection: &Selection<'_>) -> Result<Verb> {
        if selection.instance.is_some_and(|instance| instance != self.description.instance)
            || selection.pin.is_some_and(|pin| self.source != Source::Wasm(pin))
        {
            return Err(Error::Incompatible);
        }
        self.description.negotiate(selection.kind, selection.expected)
    }
}

struct Bound {
    installation: Installation,
    kind: EntityId,
    verb: Verb,
    scope: EntityId,
    config: Vec<u8>,
    handler: Mutex<Handler>,
}
#[derive(Default)]
struct Catalog {
    providers: HashMap<Installation, Arc<Provider>>,
    bindings: HashMap<Binding, Arc<Bound>>,
    edges: HashMap<Edge, task::Grant>,
}

impl Catalog {
    fn retire(&mut self, id: Binding) {
        self.bindings.remove(&id);
        self.edges.retain(|edge, grant| edge.0 != Caller::Extension(id) && grant.target != id);
    }
}

#[derive(Default)]
pub struct Registry {
    pub(crate) capabilities: Vec<EntityId>,
    catalog: RwLock<Catalog>,
}

impl Registry {
    pub fn new(capabilities: Vec<EntityId>) -> Self { Self { capabilities, ..Self::default() } }

    pub fn install_native<F>(&self, description: Description, handler: F) -> Result<Installation>
    where F: FnMut(Request<'_>) -> Result<Step> + Clone + Send + Sync + 'static {
        self.install(description, Source::Native, Arc::new(move || Ok(Box::new(handler.clone()))))
    }

    /// One fresh handler per binding and per separately scheduled task.
    pub fn install_native_factory<F, H>(&self, description: Description, factory: F) -> Result<Installation>
    where
        F: Fn() -> H + Send + Sync + 'static,
        H: FnMut(Request<'_>) -> Result<Step> + Send + 'static,
    {
        self.install(description, Source::Native, Arc::new(move || Ok(Box::new(factory()))))
    }

    pub(crate) fn install(&self, description: Description, source: Source, create: Factory) -> Result<Installation> {
        description.validate(&self.capabilities)?;
        let id = Installation(fresh());
        self.catalog.write().unwrap().providers.insert(id, Arc::new(Provider { description, source, create }));
        Ok(id)
    }

    pub fn installed(&self) -> Vec<(Installation, Source, Description)> {
        self.catalog.read().unwrap().providers.iter().map(|(id, p)| (*id, p.source, p.description.clone())).collect()
    }

    /// Enumerate only matching candidates, without starting code or granting a call.
    /// Registration order is deterministic. It is never used to silently resolve a tie.
    pub fn candidates(&self, selection: &Selection<'_>) -> Vec<Installation> {
        let mut matches: Vec<_> =
            self.catalog.read().unwrap().providers.iter().filter(|(_, p)| p.matches(selection).is_ok()).map(|(id, _)| *id).collect();
        matches.sort_by_key(|id| id.0);
        matches
    }

    pub fn uninstall(&self, id: Installation) {
        let mut catalog = self.catalog.write().unwrap();
        catalog.providers.remove(&id);
        let removed: Vec<_> = catalog.bindings.iter().filter(|(_, b)| b.installation == id).map(|(key, _)| *key).collect();
        for key in removed {
            catalog.retire(key)
        }
    }

    pub fn bind(&self, id: Installation, selection: Selection<'_>) -> Result<Binding> {
        let provider = self.catalog.read().unwrap().providers.get(&id).cloned().ok_or(Error::Missing)?;
        if selection.config.len() > MAX_MESSAGE {
            return Err(Error::Budget);
        }
        let verb = provider.matches(&selection)?;
        // Never enter user or engine code while holding the catalog lock.
        let handler = Mutex::new((provider.create)()?);
        let mut catalog = self.catalog.write().unwrap();
        if !catalog.providers.contains_key(&id) {
            return Err(Error::Stale);
        }
        let key = Binding(fresh());
        catalog.bindings.insert(
            key,
            Arc::new(Bound { installation: id, kind: selection.kind, verb, scope: selection.scope, config: selection.config, handler }),
        );
        Ok(key)
    }

    pub fn unbind(&self, key: Binding) { self.catalog.write().unwrap().retire(key) }

    /// A grant permits a complete request and reply under the selected contracts.
    /// The application checks principal, effect and data policy before granting.
    pub fn grant(&self, from: Caller, slot: u32, to: Binding) -> Result<()> {
        let mut c = self.catalog.write().unwrap();
        let target = c.bindings.get(&to).ok_or(Error::Missing)?;
        if let Caller::Extension(caller) = from {
            if c.bindings.get(&caller).ok_or(Error::Missing)?.scope != target.scope {
                return Err(Error::Denied);
            }
        }
        let prior = c.edges.insert(Edge(from, slot), task::Grant::new(to));
        drop(c);
        drop(prior);
        Ok(())
    }

    pub fn revoke(&self, from: Caller, slot: u32) { self.catalog.write().unwrap().edges.remove(&Edge(from, slot)); }

    /// A root call names the expected binding. Reusing a slot cannot redirect queued data.
    pub fn invoke(&self, slot: u32, expected: Binding, input: &[u8], deadline: Instant) -> Result<Vec<u8>> {
        let mut call = Call { registry: self, deadline, started: fresh(), stack: vec![], observed: vec![], steps: 32 };
        let answer = call.run(Edge(Caller::Host, slot), Some(expected), input)?;
        call.current()?;
        Ok(answer)
    }
}

/// Track every dependency until the outermost result is ready, even after nested returns.
struct Call<'a> {
    registry: &'a Registry,
    deadline: Instant,
    started: u64,
    stack: Vec<Binding>,
    observed: Vec<(Edge, Binding, u64)>,
    steps: usize,
}

impl Call<'_> {
    fn current(&self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(Error::Budget);
        }
        let c = self.registry.catalog.read().unwrap();
        for (key, binding, generation) in &self.observed {
            if !c.edges.get(key).is_some_and(|grant| grant.matches(*binding, *generation)) {
                return Err(Error::Stale);
            }
        }
        Ok(())
    }

    fn run(&mut self, edge: Edge, expected: Option<Binding>, input: &[u8]) -> Result<Vec<u8>> {
        self.current()?;
        let (id, bound) = {
            let catalog = self.registry.catalog.read().unwrap();
            let grant = catalog.edges.get(&edge).ok_or(Error::Denied)?;
            let (id, revision) = (grant.target, grant.revision);
            // A slot granted or reassigned after an outer call began cannot receive its data.
            if revision >= self.started {
                return Err(Error::Stale);
            }
            if expected.is_some_and(|want| id != want) {
                return Err(Error::Stale);
            }
            if self.stack.contains(&id) || self.stack.len() >= 8 {
                return Err(Error::Budget);
            }
            self.observed.push((edge, id, revision));
            (id, Arc::clone(catalog.bindings.get(&id).ok_or(Error::Missing)?))
        };
        bound.verb.arguments.check(input)?;
        self.stack.push(id);
        let mut continuation: Option<(Vec<u8>, Vec<u8>)> = None;
        loop {
            self.steps = self.steps.checked_sub(1).ok_or(Error::Budget)?;
            let (data, resume) = match &continuation {
                Some((reply, state)) => (reply.as_slice(), Some(state.as_slice())),
                None => (input, None),
            };
            let req = Request { kind: bound.kind, verb: bound.verb.id, config: &bound.config, input: data, resume };
            let step = {
                let mut handle = bound.handler.try_lock().map_err(|_| Error::Guest("binding busy or poisoned".into()))?;
                self.current()?;
                handle(req)?
            };
            self.current()?;
            match step {
                Step::Return(answer) => {
                    bound.verb.returns.check(&answer)?;
                    self.stack.pop();
                    return Ok(answer);
                }
                Step::Call { slot, input, state } => {
                    if state.len() > MAX_MESSAGE {
                        return Err(Error::Budget);
                    }
                    let reply = self.run(Edge(Caller::Extension(id), slot), None, &input)?;
                    continuation = Some((reply, state));
                }
            }
        }
    }
}
