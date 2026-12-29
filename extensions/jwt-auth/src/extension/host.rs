//! One approved provider per agent. No global registry, node or credential
//! is exposed to a guest. Each policy revision owns its own bound endpoints.
use super::{description, guest::Guest, messages::*, protocol::*};
use crate::{
    bound_policy::{BoundPolicy, ReadOperation},
    graph::{PolicyGraph, PolicyQueries},
    JwtContext, PolicyConfig,
};
use ankql::ast::{Predicate, Resolved};
use ankurah::{BaseComponent, Context, EntityId};
use ankurah_core::{entity::Entity, error::ValidationError, policy::AccessDenied, util::Iterable};
use ankurah_core_types::ComponentId;
use ankurah_extensions::{
    guest::Request,
    host::{Binding, Caller, Installation, Registry, Selection},
    package::Release,
    task::Service,
    Error, Result as ExtResult,
};
use std::{
    collections::BTreeSet,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

struct Installed {
    registry: Registry,
    installation: Installation,
    pin: Option<Release>,
    next_slot: AtomicU32,
}

/// A validated, explicitly selected evaluator. Clones share compiled code.
/// Every binding and task still receives its own isolated guest instance.
#[derive(Clone)]
pub struct Provider(Arc<Installed>);

#[cfg(feature = "test-helpers")]
static TEST_PROVIDER: std::sync::OnceLock<fn() -> Provider> = std::sync::OnceLock::new();

impl Provider {
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn set_test_factory(factory: fn() -> Self) { TEST_PROVIDER.set(factory).expect("only one factory per conformance test binary"); }
    pub(crate) fn for_agent() -> Self {
        #[cfg(feature = "test-helpers")]
        if let Some(factory) = TEST_PROVIDER.get() {
            return factory();
        }
        Self::native().expect("built-in JWT description must be valid")
    }

    pub fn native() -> ExtResult<Self> {
        let registry = Registry::default();
        let installation = registry.install_native_factory(description()?, || {
            let mut guest = Guest::default();
            move |req: Request<'_>| guest.step(req)
        })?;
        Ok(Self(Arc::new(Installed { registry, installation, pin: None, next_slot: AtomicU32::new(0) })))
    }

    /// Only pass a package whose publisher AND implementation you authorize
    /// to decide local policy. A matching contract alone is insufficient.
    #[cfg(all(feature = "extension-wasmtime", not(target_arch = "wasm32")))]
    pub fn from_verified(package: &ankurah_extensions::package::Verified) -> ExtResult<Self> {
        let expected = description()?;
        let actual = package.document().understand(&[])?;
        if actual.instance != expected.instance {
            return Err(Error::Incompatible);
        }
        for kind in expected.types {
            for verb in kind.verbs {
                actual.negotiate(kind.id, &verb)?;
            }
        }
        let registry = Registry::default();
        let installation = registry.install_wasm(package)?;
        Ok(Self(Arc::new(Installed { registry, installation, pin: Some(package.release()), next_slot: AtomicU32::new(0) })))
    }

    pub fn release(&self) -> Option<Release> { self.0.pin }

    fn bind<I: Method>(&self, config: Vec<u8>) -> ExtResult<Endpoint<I>> {
        let slot = self.0.next_slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1)).map_err(|_| Error::Budget)?;
        let binding = self.0.registry.bind(
            self.0.installation,
            Selection {
                kind: id::<JwtPolicy>(),
                expected: &I::verb()?,
                instance: Some(id::<JwtAgentInstance>()),
                scope: EntityId::random(),
                config,
                pin: self.0.pin,
            },
        )?;
        let endpoint = Endpoint { owner: self.clone(), slot, binding, lane: Mutex::new(()), method: PhantomData };
        self.0.registry.grant(Caller::Host, slot, binding)?;
        Ok(endpoint)
    }

    /// Require exactly one successful service call. Only the first item of
    /// the handler's tuple crosses into the guest. Keep the second item
    /// locally, including the original typed error if the operation failed.
    async fn task<I, A, O, T, F>(
        &self,
        input: I,
        service: Service<A, O>,
        operation: impl FnOnce(A) -> F + Send,
    ) -> anyhow::Result<(I::Reply, T)>
    where
        I: Method,
        A: BaseComponent + Send,
        O: BaseComponent + Send,
        T: Send,
        F: std::future::Future<Output = anyhow::Result<(O, T)>> + Send,
    {
        let endpoint = self.bind::<I>(vec![])?;
        let key = codec();
        let mut retained = None;
        let out = &mut retained;
        let grant = service.once(&key, move |args| async move {
            match operation(args).await {
                Ok((value, local)) => {
                    *out = Some(Ok(local));
                    Ok(value)
                }
                Err(error) => {
                    *out = Some(Err(error));
                    Err(Error::Denied)
                }
            }
        });
        let answer = self.0.registry.invoke_task(endpoint.slot, endpoint.binding, send(input)?, grant, 1).await;
        let local = match retained {
            Some(result) => result?,
            None => return Err(answer.err().unwrap_or(Error::Denied).into()),
        };
        Ok((receive(&answer?)?, local))
    }

    pub(crate) async fn watch(&self, context: Context) -> anyhow::Result<Arc<PolicyQueries>> {
        let (_, queries) = self
            .task(StartRequest {}, WATCH, move |_| async move {
                let queries = Arc::new(PolicyQueries::new(&context)?);
                queries.wait_durable_answered().await?;
                Ok((Ready {}, queries))
            })
            .await?;
        Ok(queries)
    }

    pub(crate) async fn fetch(&self, context: Context, model: ComponentId) -> anyhow::Result<()> {
        self.task(PreflightRequest { model: pack(&model)? }, FETCH, move |_| async move {
            let graph = PolicyGraph::fetch(&context, ankurah::CachePolicy::Tracked).await?;
            Ok((PolicyRows { records: pack(&graph)? }, ()))
        })
        .await?;
        Ok(())
    }

    // Verification uses the original host keys. The guest may veto, but it
    // can never mint a context, substitute claims, or skip verification.
    pub(crate) async fn authenticate(
        &self,
        verify: impl FnOnce() -> Result<Vec<JwtContext>, ValidationError> + Send,
    ) -> Result<Vec<JwtContext>, ValidationError> {
        let (decision, contexts) = self
            .task(AuthenticateRequest {}, VERIFY, move |_| async move {
                let contexts = verify()?;
                Ok((VerifiedPrincipals { principals: principals(&contexts)? }, contexts))
            })
            .await
            .map_err(|error| {
                error
                    .downcast::<ValidationError>()
                    .unwrap_or_else(|_| ValidationError::ValidationFailed("JWT extension verification failed".into()))
            })?;
        decision.enforce().map_err(|e| ValidationError::ValidationFailed(e.to_string()))?;
        Ok(contexts)
    }

    pub(crate) fn check_schema(&self, request: SchemaRequest) -> Result<(), AccessDenied> {
        let floor = request.check();
        let answer = access(self.bind::<SchemaRequest>(vec![]).and_then(|bound| bound.invoke(request)));
        floor?;
        answer?.enforce()
    }

    pub(crate) fn compile(&self, graph: &PolicyGraph, protected: BTreeSet<ComponentId>) -> ExtResult<ActivePolicy> {
        let request = CompileRequest { records: pack(graph)?, protected_models: pack(&protected)? };
        let compiled = self.bind::<CompileRequest>(vec![])?.invoke(request)?;
        ActivePolicy::new(self, compiled.rules)
    }

    #[cfg(feature = "test-helpers")]
    pub(crate) fn fixture(&self, config: Arc<PolicyConfig>, catalog: &dyn crate::PolicyCatalog) -> ExtResult<ActivePolicy> {
        ActivePolicy::new(self, pack(&BoundPolicy::bind(config, catalog))?)
    }
}

struct Endpoint<I> {
    owner: Provider,
    slot: u32,
    binding: Binding,
    lane: Mutex<()>,
    method: PhantomData<fn(I)>,
}
impl<I: Method> Endpoint<I> {
    fn invoke(&self, input: I) -> ExtResult<I::Reply> {
        let request = send(input)?;
        let response = {
            // Serialize concurrent calls to this one synchronous store only.
            let _lane = self.lane.lock().map_err(|_| Error::Stale)?;
            self.owner.0.registry.invoke(self.slot, self.binding, &request, Instant::now() + Duration::from_secs(5))?
        };
        receive(&response)
    }
}
impl<I> Drop for Endpoint<I> {
    fn drop(&mut self) { self.owner.0.registry.unbind(self.binding) }
}

pub(crate) struct ActivePolicy {
    // Mirrors configuration, field projections and readiness. Every
    // authorization decision, including fixture tests, goes through a verb.
    metadata: BoundPolicy,
    access: Endpoint<AccessRequest>,
    read: Endpoint<ReadRequest>,
    write: Endpoint<WriteRequest>,
}

fn principals(data: &impl Iterable<JwtContext>) -> ExtResult<Vec<u8>> {
    pack(&data.iterable().map(Principal::project).collect::<ExtResult<Vec<_>>>()?)
}

fn access<T>(value: ExtResult<T>) -> Result<T, AccessDenied> {
    value.map_err(|err| {
        tracing::warn!("JWT extension call failed: {err}");
        AccessDenied::ByPolicy("JWT extension unavailable")
    })
}

impl Decision {
    fn enforce(self) -> Result<(), AccessDenied> {
        match (self.allowed, self.model, self.reason.as_deref()) {
            (true, None, None) => Ok(()),
            (false, Some(model), None) => Err(AccessDenied::ModelDenied(access(unpack(&model))?)),
            // Never intern arbitrary guest strings into the host.
            (false, None, Some(reason)) => Err(AccessDenied::ByPolicy(match reason {
                "NoUser context cannot write events" => "NoUser context cannot write events",
                "Only privileged contexts may write JWT policy entities" => "Only privileged contexts may write JWT policy entities",
                "No existing membership grants edit access to this entity" => "No existing membership grants edit access to this entity",
                "Write outside permitted scope" => "Write outside permitted scope",
                "Write scope predicate could not be evaluated" => "Write scope predicate could not be evaluated",
                _ => "JWT policy rejected the request",
            })),
            _ => Err(AccessDenied::ByPolicy("invalid JWT policy decision")),
        }
    }
}

impl ActivePolicy {
    fn new(provider: &Provider, rules: Vec<u8>) -> ExtResult<Self> {
        Ok(Self {
            metadata: unpack(&rules)?,
            access: provider.bind(rules.clone())?,
            read: provider.bind(rules.clone())?,
            write: provider.bind(rules)?,
        })
    }
    pub(crate) fn config(&self) -> Arc<PolicyConfig> { self.metadata.config() }
    pub(crate) fn is_bound(&self, model: &ComponentId) -> bool { self.metadata.is_bound(model) }

    pub(crate) fn can_access_model(&self, data: &impl Iterable<JwtContext>, model: &ComponentId) -> Result<(), AccessDenied> {
        access(self.access.invoke(AccessRequest { principals: access(principals(data))?, model: access(pack(model))? }))?.enforce()
    }

    pub(crate) fn read_predicate(
        &self,
        data: &impl Iterable<JwtContext>,
        operation: ReadOperation,
    ) -> Result<Predicate<Resolved>, AccessDenied> {
        let request = ReadRequest { principals: access(principals(data))?, retrieve: matches!(operation, ReadOperation::Retrieve) };
        access(unpack(&access(self.read.invoke(request))?.predicate))
    }

    pub(crate) fn check_write(&self, context: &JwtContext, before: Option<&Entity>, after: &Entity) -> Result<(), AccessDenied> {
        let models = after.memberships();
        let properties = self.metadata.write_fields(&models);
        let image = |entity: &Entity| -> Result<Vec<u8>, AccessDenied> {
            let mut fields = std::collections::BTreeMap::new();
            for property in &properties {
                if let Some(value) = entity.property_value(property)? {
                    fields.insert(*property, value);
                }
            }
            access(pack(&Image { models: entity.memberships(), fields }))
        };
        let request = WriteRequest {
            principal: access(Principal::project(context).and_then(|p| pack(&p)))?,
            before: before.map(image).transpose()?,
            after: image(after)?,
        };
        access(self.write.invoke(request))?.enforce()
    }
}
