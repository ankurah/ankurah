//! Observe which component policies a selection loads before the read filter runs.

mod common;
use common::{create_albums, Album, Pet};

use ankql::ast::{Predicate, Resolved};
use ankurah::core::{
    entity::Entity,
    error::ValidationError,
    node::NodeInner,
    policy::{AccessDenied, DefaultContext, PolicyAgent, DEFAULT_CONTEXT},
    storage::StorageEngine,
    util::Iterable,
};
use ankurah::proto::{self, ComponentId};
use ankurah::{signals::Peek, Context, Node};
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn entity_queries_preflight_selected_components_before_filtering_by_policy() -> Result<()> {
    let (agent, ctx) = albums().await?;
    let album = ctx.resolve_model_id::<Album>().await?;

    agent.forget();
    assert_eq!(ctx.fetch::<Entity>(("MEMBEROF(?)", album)).await?.len(), 2);
    assert_eq!(agent.preflights(), [album]);

    agent.forget();
    assert_eq!(ctx.query_wait::<Entity>(("MEMBEROF(?)", album)).await?.ids().len(), 2);
    assert_eq!(agent.preflights(), [album]);
    Ok(())
}

#[tokio::test]
async fn typed_queries_reuse_bound_policy_and_preflight_other_referenced_components() -> Result<()> {
    let (agent, ctx) = albums().await?;
    let album = ctx.resolve_model_id::<Album>().await?;
    let pet = ctx.resolve_model_id::<Pet>().await?;
    let selection = "MEMBEROF(?) AND year > '1990'";

    agent.forget();
    let local = ankurah::FetchArgs::local_only(ankurah::selection!("true"));
    assert!(ctx.fetch::<Album>(local).await?.is_empty(), "local reads must still apply the policy filter");
    assert!(agent.preflights().is_empty());

    // Local installation alone does not prepare policy for the next live query.
    assert_eq!(ctx.query_wait::<Album>("true").await?.ids().len(), 2);
    assert_eq!(agent.preflights(), [album]);

    agent.forget();
    let albums = ctx.fetch::<Album>((selection, Album)).await?;
    assert_eq!(albums.len(), 1);
    assert_eq!(agent.preflights(), [album]);

    // A bound live query reuses the loaded policy and still returns the same album.
    let query = ctx.query::<Album>((selection, Album))?;
    assert!(query.selection().peek().is_some());
    query.wait_initialized().await?;
    assert_eq!(query.ids(), [albums[0].id()]);
    assert_eq!(agent.preflights(), [album]);

    // Even a negated membership references a component whose policy must be loaded.
    agent.forget();
    assert_eq!(ctx.fetch::<Album>(("NOT MEMBEROF(?)", pet)).await?.len(), 2);
    assert_eq!(BTreeSet::from_iter(agent.preflights()), BTreeSet::from([album, pet]));

    // The predicate alone can reference a component that needs policy.
    agent.forget();
    assert_eq!(ctx.fetch::<Entity>(("MEMBEROF(?)", Album)).await?.len(), 2);
    assert_eq!(BTreeSet::from_iter(agent.preflights()), BTreeSet::from([album]));

    agent.forget();
    let query = ctx.query_wait::<Album>(("MEMBEROF(?) AND NOT MEMBEROF(?)", Album, Pet)).await?;
    assert_eq!(query.ids().len(), 2);
    assert_eq!(BTreeSet::from_iter(agent.preflights()), BTreeSet::from([album, pet]));
    Ok(())
}

async fn albums() -> Result<(PreflightAgent, Context)> {
    let agent = PreflightAgent::default();
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    node.wait_ready().await?;
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    create_albums(&ctx, [1985, 1995]).await?;
    Ok((agent, ctx))
}

#[tokio::test]
async fn privileged_local_reads_can_bootstrap_before_policy_is_loaded() -> Result<()> {
    let ready = Arc::new(tokio::sync::Notify::new());
    let agent = PreflightAgent(Default::default(), Some(ready.clone()));
    let node = Node::new(Arc::new(SledStorageEngine::new_test()?), agent);
    let local = ankurah::FetchArgs::local_only(ankurah::selection!("true"));
    let ctx = node.privileged_context();
    let rows = tokio::time::timeout(std::time::Duration::from_secs(5), ctx.fetch::<Album>(local)).await??;
    ready.notify_one();
    assert!(rows.is_empty());
    Ok(())
}

/// Only members of preflighted components pass the read filter.
#[derive(Clone, Default)]
struct PreflightAgent(Arc<Mutex<Vec<ComponentId>>>, Option<Arc<tokio::sync::Notify>>);

impl PreflightAgent {
    fn forget(&self) { self.0.lock().unwrap().clear(); }

    fn preflights(&self) -> Vec<ComponentId> { self.0.lock().unwrap().clone() }
}

#[async_trait::async_trait]
impl PolicyAgent for PreflightAgent {
    type ContextData = &'static DefaultContext;

    async fn wait_local_policy(&self) {
        if let Some(ready) = &self.1 {
            ready.notified().await;
        }
    }

    fn policy_loaded(&self, model: ComponentId) -> bool { self.0.lock().unwrap().contains(&model) }

    async fn preflight<SE: StorageEngine + Send + Sync + 'static>(
        &self,
        _: &Node<SE, Self>,
        model: ComponentId,
    ) -> Result<(), ankurah::core::error::RetrievalError> {
        self.0.lock().unwrap().push(model);
        Ok(())
    }

    fn query_predicate<C>(&self, _: &C) -> Result<Predicate<Resolved>, AccessDenied>
    where C: Iterable<Self::ContextData> {
        let loaded = self.0.lock().unwrap();
        Ok(loaded
            .iter()
            .fold(Predicate::False, |admitted, model| Predicate::Or(Box::new(admitted), Box::new(Predicate::member_of(*model)))))
    }

    fn sign_request<SE: StorageEngine, C>(
        &self,
        _: &NodeInner<SE, Self>,
        data: &C,
        _: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied>
    where
        C: Iterable<Self::ContextData>,
    {
        Ok(data.iterable().map(|_| proto::AuthData(vec![])).collect())
    }

    async fn check_request<SE: StorageEngine, A>(
        &self,
        _: &Node<SE, Self>,
        auth: &A,
        _: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, ValidationError>
    where
        A: Iterable<proto::AuthData> + Send + Sync,
    {
        Ok(auth.iterable().map(|_| DEFAULT_CONTEXT).collect())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &Self::ContextData,
        _: &Entity,
        _: &Entity,
        _: &proto::Event,
    ) -> Result<Option<proto::Attestation>, AccessDenied> {
        Ok(None)
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &proto::EntityId,
        _: &proto::Attested<proto::Event>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn attest_state<SE: StorageEngine>(&self, _: &Node<SE, Self>, _: &proto::EntityState) -> Option<proto::Attestation> { None }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &proto::EntityId,
        _: &proto::Attested<proto::EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn check_write(&self, _: &Self::ContextData, _: &Entity, _: Option<&proto::Event>) -> Result<(), AccessDenied> { Ok(()) }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &proto::EntityId,
        _: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}
