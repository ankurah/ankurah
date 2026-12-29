use std::{collections::BTreeSet, sync::Arc};

use ankurah::{
    proto::ComponentId,
    signals::{Mut, Wait},
    Context,
};
use ankurah_core::{node::WeakNode, storage::StorageEngine};

use crate::{graph, JwtAgent, JwtContext, JwtKeys, PolicyConfig};

#[cfg(not(feature = "extension"))]
use crate::bound_policy::BoundPolicy;
#[cfg(feature = "extension")]
use crate::extension::{ActivePolicy as BoundPolicy, Provider};

/// The locally loaded policy and verification keys. Private signing material stays local.
#[derive(Clone)]
pub struct AgentState {
    pub config: Arc<PolicyConfig>,
    pub keys: Option<JwtKeys>,
    #[cfg(feature = "extension")]
    pub(crate) provider: Provider,
    /// Latest failure to execute or decode a policy update, cleared on recovery.
    #[cfg(feature = "extension")]
    pub extension_error: Option<String>,
    pub(crate) config_loaded: bool,
    pub(crate) policy: Option<Arc<BoundPolicy>>,
    pub(crate) policy_models: BTreeSet<ComponentId>,
}

impl AgentState {
    pub(crate) fn new(config: PolicyConfig, keys: Option<JwtKeys>, config_loaded: bool) -> Self {
        Self {
            #[cfg(feature = "extension")]
            provider: Provider::for_agent(),
            #[cfg(feature = "extension")]
            extension_error: None,
            config: Arc::new(config),
            keys,
            config_loaded,
            policy: None,
            policy_models: BTreeSet::new(),
        }
    }

    pub(crate) fn ready(&self) -> bool { self.config_loaded && self.keys.is_some() }
}

/// Load each policy model through its own livequery; observe stored IDs without resolving policy labels.
pub(crate) async fn start_policy_sync<SE: StorageEngine + Send + Sync + 'static>(
    node: WeakNode<SE, JwtAgent>,
    state: Mut<AgentState>,
    loaded: futures::channel::oneshot::Sender<anyhow::Result<()>>,
) {
    let initialize = async {
        let owner = node.upgrade().ok_or(ankurah_core::error::NodeDropped)?;
        let catalog = owner.catalog.clone();
        let epoch = owner.epoch();
        let changed = Mut::new(());
        let subscription = owner.catalog.subscribe_changes({
            let changed = changed.clone();
            move || changed.set(())
        });
        drop(owner);
        let models = changed.wait_for(move |_| graph::bind_models(&catalog, epoch).ok()).await;
        drop(subscription);
        state.update(|state| state.policy_models = models);

        let owner = node.upgrade().ok_or(ankurah_core::error::NodeDropped)?;
        let context = Context::new_weak(&owner, JwtContext::NoUser);
        drop(owner);
        #[cfg(not(feature = "extension"))]
        let queries = {
            let queries = Arc::new(graph::PolicyQueries::new(&context)?);
            queries.wait_durable_answered().await?;
            queries
        };
        #[cfg(feature = "extension")]
        let provider = state.with(|state| state.provider.clone());
        #[cfg(feature = "extension")]
        let queries = provider.watch(context).await?;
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
                    #[cfg(feature = "extension")]
                    let policy = provider
                        .compile(&graph, policy_models)?
                        .ok_or_else(|| anyhow::anyhow!("waiting for a complete JWT policy graph"))?;
                    #[cfg(not(feature = "extension"))]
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
                        #[cfg(feature = "extension")]
                        {
                            state.extension_error = None;
                        }
                        state.config = policy.config();
                        state.policy = Some(Arc::new(policy));
                        state.config_loaded = true;
                    }
                    Err(_error) => {
                        #[cfg(feature = "extension")]
                        {
                            state.extension_error = _error.downcast_ref::<ankurah_extensions::Error>().map(ToString::to_string);
                        }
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
        state
            .wait_for(|state| {
                #[cfg(feature = "extension")]
                if let Some(error) = &state.extension_error {
                    return Some(Err(anyhow::anyhow!("JWT policy extension failed during startup: {error}")));
                }
                (state.ready() && state.policy.is_some()).then_some(Ok::<_, anyhow::Error>(()))
            })
            .await?;
        Ok::<_, anyhow::Error>((queries, subscriptions))
    };
    match initialize.await {
        Ok((_queries, _subscriptions)) => {
            let _ = loaded.send(Ok(()));
            std::future::pending::<()>().await;
        }
        Err(error) => {
            let _ = loaded.send(Err(error));
        }
    }
}
