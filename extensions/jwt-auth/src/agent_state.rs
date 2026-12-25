use std::{collections::BTreeSet, sync::Arc};

use ankurah::{
    proto::ComponentId,
    signals::{Mut, Wait},
    Context,
};
use ankurah_core::{node::WeakNode, storage::StorageEngine};

use crate::{
    bound_policy::BoundPolicy,
    graph::{self, PolicyQueries},
    JwtAgent, JwtContext, JwtKeys, PolicyConfig,
};

/// The locally loaded policy and verification keys. Private signing material stays local.
#[derive(Clone)]
pub struct AgentState {
    pub config: Arc<PolicyConfig>,
    pub keys: Option<JwtKeys>,
    pub(crate) config_loaded: bool,
    pub(crate) policy: Option<Arc<BoundPolicy>>,
    pub(crate) policy_models: BTreeSet<ComponentId>,
}

impl AgentState {
    pub(crate) fn new(config: PolicyConfig, keys: Option<JwtKeys>, config_loaded: bool) -> Self {
        Self { config: Arc::new(config), keys, config_loaded, policy: None, policy_models: BTreeSet::new() }
    }

    pub(crate) fn ready(&self) -> bool { self.config_loaded && self.keys.is_some() }
}

/// Load each policy model through its own livequery; observe stored IDs without resolving policy labels.
pub(crate) async fn start_policy_sync<SE: StorageEngine + Send + Sync + 'static>(
    node: WeakNode<SE, JwtAgent>,
    state: Mut<AgentState>,
    authoring: Arc<tokio::sync::Mutex<()>>,
    loaded: futures::channel::oneshot::Sender<anyhow::Result<()>>,
) {
    let initialize = async {
        let owner = node.upgrade().ok_or(ankurah_core::error::NodeDropped)?;
        let catalog = owner.catalog.clone();
        let epoch = owner.epoch();
        let changed = Mut::new(true);
        let subscription = owner.catalog.subscribe_changes({
            let changed = changed.clone();
            move || changed.set(true)
        });
        drop(owner);
        let models = changed.wait_for(move |_| graph::bind_models(&catalog, epoch).ok()).await;
        state.update(|state| state.policy_models = models);

        let owner = node.upgrade().ok_or(ankurah_core::error::NodeDropped)?;
        let queries = Arc::new(PolicyQueries::new(&Context::new_weak(&owner, JwtContext::NoUser))?);
        drop(owner);
        queries.wait_durable_answered().await?;
        let refresh = {
            let queries = Arc::downgrade(&queries);
            let state = state.clone();
            // Serialize snapshot through publication so a slower refresh cannot replace newer policy.
            // Release before notifying listeners, which may trigger another refresh.
            let refresh_lock = std::sync::Mutex::new(());
            Arc::new(move || {
                let Some(queries) = queries.upgrade() else { return };
                let guard = refresh_lock.lock().unwrap_or_else(|error| error.into_inner());
                let policy_models = state.with(|state| state.policy_models.clone());
                let loaded = queries.snapshot().and_then(|graph| {
                    let policy = BoundPolicy::from_graph(&graph, policy_models)?;
                    let mut keys = graph.keys.values();
                    let (Some(key), None) = (keys.next(), keys.next()) else {
                        anyhow::bail!("waiting for one JWT verification key");
                    };
                    Ok((policy, key.public_key_pem.clone(), JwtKeys::from_public_pem(&key.public_key_pem)?))
                });
                if let Err(error) = &loaded {
                    tracing::debug!("JWT policy graph is not ready: {error}");
                }
                // Write only the fields this refresh owns, so a concurrent `set_keys` or `update_config` is not lost.
                state.update_before_notify(|state| match loaded {
                    Ok((policy, pem, verify_keys)) => {
                        let signing_matches = match &state.keys {
                            Some(JwtKeys::Signing(signing)) => signing.public_key_pem().is_ok_and(|local| local == pem),
                            _ => false,
                        };
                        if !signing_matches {
                            if matches!(state.keys, Some(JwtKeys::Signing(_))) {
                                tracing::warn!(
                                    "JWT signing key does not match the stored verification key; this node now verifies tokens but can no longer sign them"
                                );
                            }
                            state.keys = Some(verify_keys);
                        }
                        state.config = policy.config();
                        state.policy = Some(Arc::new(policy));
                        state.config_loaded = true;
                    }
                    Err(_) => {
                        state.policy = None;
                        state.config_loaded = false;
                    }
                }, || drop(guard));
            })
        };
        let subscriptions = queries.subscribe({
            let refresh = refresh.clone();
            move || refresh()
        });
        refresh();
        state.wait_for(|state| (state.ready() && state.policy.is_some()).then_some(())).await;
        Ok::<_, anyhow::Error>((queries, subscriptions, subscription, changed))
    };
    match initialize.await {
        Ok((queries, _subscriptions, catalog_subscription, changed)) => {
            if !node.upgrade().is_some_and(|owner| owner.durable) {
                drop(catalog_subscription);
                let _ = loaded.send(Ok(()));
                return std::future::pending().await;
            }
            // Coalesce catalog changes and write outside the reactor callback. Repair any
            // import interrupted before binding on the previous run before reporting ready.
            let mut startup = Some(loaded);
            loop {
                changed.set(false);
                {
                    let _authoring = authoring.lock().await;
                    let Some(owner) = node.upgrade() else { return };
                    if let Some(policy) = state.with(|state| state.policy.clone()) {
                        let context = owner.privileged_context();
                        if let Err(error) = queries.bind_imports(&context, &owner.catalog, &policy).await {
                            tracing::warn!(%error, "could not read pending JWT bindings");
                        }
                    }
                }
                if let Some(loaded) = startup.take() {
                    let _ = loaded.send(Ok(()));
                }
                changed.wait_value(true).await;
            }
        }
        Err(error) => {
            let _ = loaded.send(Err(error));
        }
    }
}
