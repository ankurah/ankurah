mod common;

use ankql::ast::Predicate;
use ankurah::core::schema::ComponentDescriptorExt;
use ankurah::core::{
    entity::Entity,
    error::ValidationError,
    node::{Node as NodeAlias, NodeInner},
    policy::{AccessDenied, DefaultContext, PolicyAgent, DEFAULT_CONTEXT},
    storage::{StorageCommitOutcome, StorageEngine, StorageTransaction},
    util::Iterable,
};
use ankurah::proto::{self, Attested, EventId};
use ankurah::{Mutable, Node, PermissiveAgent};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;
use async_trait::async_trait;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use ankurah::BaseComponent;
use common::{Album, Pet};

#[tokio::test]
async fn peer_get_preserves_denial_and_absence_even_with_a_cached_entity() -> Result<()> {
    use ankurah::core::error::RetrievalError;

    let agent = BridgePolicyAgent::new();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    server.wait_ready().await?;
    let context = server.context_async(DEFAULT_CONTEXT).await?;
    let trx = context.begin();
    let id = trx.create(&Pet { name: "Nori".into(), age: "3".into() }).await?.id();
    trx.commit().await?;

    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let _connection = LocalProcessConnection::new(&client, &server).await?;
    let reader = client.context_async(DEFAULT_CONTEXT).await?;
    let retained = reader.get::<Pet>(id).await?;
    agent.deny_read_states.lock().unwrap().insert(id);

    let model = *Pet::descriptor().bind_local(&server.catalog, server.epoch())?.as_entity_id().unwrap();
    let missing = proto::EntityId::random();
    let response = client.request(server.id, &DEFAULT_CONTEXT, proto::NodeRequestBody::Get { ids: vec![id, missing, model] }).await?;
    // Exercise the actual wire shape, including a successful catalog bootstrap read in the same batch.
    let response: proto::NodeResponseBody = bincode::deserialize(&bincode::serialize(&response)?)?;
    match response {
        proto::NodeResponseBody::Get(results) => assert!(matches!(
            results.as_slice(),
            [proto::GetResult::AccessDenied(denied), proto::GetResult::NotFound(absent), proto::GetResult::Found(state)]
                if *denied == id && *absent == missing && state.payload.entity_id == model
        )),
        response => panic!("unexpected response: {response:?}"),
    }
    for cached in [false, true] {
        let result = if cached { reader.get_cached::<Pet>(id).await } else { reader.get::<Pet>(id).await };
        assert!(matches!(result, Err(RetrievalError::AccessDenied(_))), "peer denial must not fall back to retained state");
        let result = if cached { reader.get_cached::<Pet>(missing).await } else { reader.get::<Pet>(missing).await };
        assert!(matches!(result, Err(RetrievalError::EntityNotFound(absent)) if absent == missing));
    }
    assert_eq!(retained.name()?, "Nori", "already-returned views remain usable");
    Ok(())
}

#[tokio::test]
async fn state_read_hook_filters_fetch_cache_and_live_updates() -> Result<()> {
    use ankurah::{component::View, core::error::RetrievalError};
    use ankurah_signals::Peek;

    let agent = BridgePolicyAgent::new();
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    node.wait_ready().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let trx = context.begin();
    let hidden = trx.create(&Pet { name: "Hidden".into(), age: "3".into() }).await?.id();
    let visible = trx.create(&Pet { name: "Visible".into(), age: "4".into() }).await?.id();
    trx.commit().await?;
    let retained = context.get::<Pet>(hidden).await?;
    let query = context.query_wait::<Pet>("true").await?;
    assert_eq!(query.peek().len(), 2);

    // The predicate still allows both entities; only the post-retrieval hook denies this one.
    agent.deny_read_states.lock().unwrap().insert(hidden);
    assert!(matches!(context.get_cached::<Pet>(hidden).await, Err(RetrievalError::AccessDenied(_))));
    let anonymous = ankurah::Context::new(node.clone(), ankurah::core::session::SessionSet::new());
    assert!(
        matches!(anonymous.get_cached::<Pet>(hidden).await, Err(RetrievalError::AccessDenied(_))),
        "an empty session set must not bypass policy"
    );
    assert_eq!(context.fetch::<Pet>("true").await?.iter().map(View::id).collect::<Vec<_>>(), vec![visible]);

    let trx = context.begin();
    trx.edit::<Pet>(retained.entity())?.name()?.insert(0, "Now ")?;
    trx.commit().await?;
    assert_eq!(query.peek().iter().map(View::id).collect::<Vec<_>>(), vec![visible]);
    let new_query = context.query_wait::<Pet>("true").await?;
    assert_eq!(new_query.peek().iter().map(View::id).collect::<Vec<_>>(), vec![visible]);

    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let _connection = LocalProcessConnection::new(&client, &node).await?;
    let reader = client.context_async(DEFAULT_CONTEXT).await?;
    let remote = reader.query_wait::<Pet>(common::nocache("true")?).await?;
    assert_eq!(remote.peek().iter().map(View::id).collect::<Vec<_>>(), vec![visible]);
    Ok(())
}

/// Counts received-event validation and allows tests to deny all reads or selected events.
#[derive(Clone)]
struct BridgePolicyAgent {
    validate_calls: Arc<AtomicUsize>,
    deny_read_events: Arc<Mutex<HashSet<EventId>>>,
    deny_reads: Arc<AtomicBool>,
    deny_read_states: Arc<Mutex<HashSet<proto::EntityId>>>,
    allow_all_events: bool,
}

impl BridgePolicyAgent {
    fn new() -> Self {
        Self {
            validate_calls: Arc::new(AtomicUsize::new(0)),
            deny_read_events: Arc::new(Mutex::new(HashSet::new())),
            deny_reads: Arc::new(AtomicBool::new(false)),
            deny_read_states: Arc::new(Mutex::new(HashSet::new())),
            allow_all_events: false,
        }
    }

    fn check_read_access(&self) -> Result<(), AccessDenied> {
        if self.deny_reads.load(Ordering::SeqCst) {
            Err(AccessDenied::ByPolicy("all reads denied by test agent"))
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl PolicyAgent for BridgePolicyAgent {
    type ContextData = &'static DefaultContext;

    fn sign_request<SE: StorageEngine, C>(
        &self,
        _node: &NodeInner<SE, Self>,
        cdata: &C,
        _request: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied>
    where
        C: Iterable<Self::ContextData>,
    {
        Ok(cdata.iterable().map(|_| proto::AuthData(vec![])).collect())
    }

    async fn check_request<SE: StorageEngine, A>(
        &self,
        _node: &NodeAlias<SE, Self>,
        auth: &A,
        _request: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, ValidationError>
    where
        A: Iterable<proto::AuthData> + Send + Sync,
    {
        Ok(auth.iterable().map(|_| DEFAULT_CONTEXT).collect())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _node: &NodeAlias<SE, Self>,
        _cdata: &Self::ContextData,
        _entity_before: &Entity,
        _entity_after: &Entity,
        _event: &proto::Event,
    ) -> Result<Option<proto::Attestation>, AccessDenied> {
        Ok(None)
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _node: &NodeAlias<SE, Self>,
        _from_node: &proto::EntityId,
        _event: &proto::Attested<proto::Event>,
    ) -> Result<(), AccessDenied> {
        self.validate_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn attest_state<SE: StorageEngine>(&self, _node: &NodeAlias<SE, Self>, _state: &proto::EntityState) -> Option<proto::Attestation> {
        None
    }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _node: &NodeAlias<SE, Self>,
        _from_node: &proto::EntityId,
        _state: &Attested<proto::EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn query_predicate<C>(&self, _data: &C) -> Result<Predicate<ankql::ast::Resolved>, AccessDenied>
    where C: Iterable<Self::ContextData> {
        self.check_read_access()?;
        Ok(Predicate::True)
    }

    fn check_reads<C>(
        &self,
        _data: &C,
        states: &[(&proto::EntityId, &proto::State)],
    ) -> std::collections::HashMap<proto::EntityId, AccessDenied>
    where
        C: Iterable<Self::ContextData>,
    {
        let denied = self.deny_read_states.lock().unwrap();
        states
            .iter()
            .filter(|(id, _)| denied.contains(id))
            .map(|(id, _)| (**id, AccessDenied::ByPolicy("state read denied by test agent")))
            .collect()
    }

    fn unrestricted_history(&self) -> bool { self.allow_all_events }

    fn check_read_event<C>(&self, _data: &C, event: &Attested<proto::Event>) -> Result<(), AccessDenied>
    where C: Iterable<Self::ContextData> {
        self.check_read_access()?;
        if self.deny_read_events.lock().unwrap().contains(&event.payload.id()) {
            return Err(AccessDenied::ByPolicy("event read denied by test agent"));
        }
        Ok(())
    }

    fn check_write(&self, _data: &Self::ContextData, _entity: &Entity, _event: Option<&proto::Event>) -> Result<(), AccessDenied> { Ok(()) }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _node: &NodeAlias<SE, Self>,
        _peer_id: &proto::EntityId,
        _assertion: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}

#[tokio::test]
async fn catalog_reads_bypass_policy_including_event_bridges() -> Result<()> {
    use ankurah::core::schema::{MODEL_COLLECTION_ID, MODEL_PROPERTY_COLLECTION_ID, PROPERTY_COLLECTION_ID};

    let agent = BridgePolicyAgent::new();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    server.wait_ready().await?;
    let context = server.context_async(DEFAULT_CONTEXT).await?;
    context.resolve_model_id::<Pet>().await?;
    agent.deny_reads.store(true, Ordering::SeqCst);

    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let _conn = LocalProcessConnection::new(&client, &server).await?;
    client.wait_ready().await.unwrap();
    let credentials = Vec::<&'static DefaultContext>::new();

    for label in [MODEL_COLLECTION_ID, PROPERTY_COLLECTION_ID, MODEL_PROPERTY_COLLECTION_ID] {
        let model = ankurah::core::schema::system_model_id(label).unwrap();
        let storage = &server.storage;
        let states = storage.fetch_states(&Predicate::MemberOf(model).into()).await?;
        assert!(!states.is_empty(), "registration must populate {label}");
        let mut state = states[0].clone();
        let entity_id = state.payload.entity_id;
        let known_head = state.payload.state.head.clone();
        // Advance the stored row with an idempotent membership event to exercise a real bridge.
        let update = proto::Event::update(
            entity_id,
            known_head.clone(),
            proto::AuthorId::Unknown,
            proto::OperationSet(vec![proto::Operation::Membership(proto::Membership::Add(
                ankurah::core::schema::system_model_id(label).unwrap(),
            ))]),
        );
        state.payload.state.head = proto::Clock::singleton(&update);
        let mut transaction = storage.transaction();
        transaction.set_state(&known_head, &state).await?;
        transaction.add_events(&[Attested::opt(update, None)]).await?;
        assert!(matches!(transaction.commit().await?, StorageCommitOutcome::Committed(_)));
        let events = storage.dump_entity_events(entity_id).await?;
        assert!(!events.is_empty());

        let requests = [
            proto::NodeRequestBody::Get { ids: vec![entity_id] },
            proto::NodeRequestBody::GetEvents { event_ids: events.iter().map(|event| event.payload.id()).collect() },
            proto::NodeRequestBody::Fetch {
                selection: Predicate::MemberOf(model).into(),
                known_matches: vec![proto::KnownEntity { entity_id, head: known_head.clone() }],
            },
            proto::NodeRequestBody::SubscribeQuery {
                query_id: proto::QueryId::new(),
                selection: Predicate::MemberOf(model).into(),
                version: 1,
                known_matches: vec![proto::KnownEntity { entity_id, head: known_head }],
            },
        ];
        for request in requests {
            match client.request(server.id, &credentials, request).await? {
                proto::NodeResponseBody::Get(results) => assert!(matches!(results.as_slice(), [proto::GetResult::Found(_)])),
                proto::NodeResponseBody::GetEvents(received) => assert_eq!(received.len(), events.len()),
                proto::NodeResponseBody::Fetch(deltas) | proto::NodeResponseBody::QuerySubscribed { deltas, .. } => {
                    let delta = deltas.iter().find(|delta| delta.entity_id == entity_id).expect("catalog row must be readable");
                    assert!(matches!(&delta.content, proto::DeltaContent::EventBridge { events } if events.len() == 1), "{delta:?}");
                }
                response => panic!("catalog read failed for {label}: {response:?}"),
            }
        }
    }

    for model in [context.resolve_model_id::<Pet>().await?, proto::ComponentId::EntityId(proto::EntityId::random())] {
        let response = client
            .request(
                server.id,
                &DEFAULT_CONTEXT,
                proto::NodeRequestBody::Fetch { selection: Predicate::MemberOf(model).into(), known_matches: vec![] },
            )
            .await?;
        assert!(matches!(response, proto::NodeResponseBody::Error(message) if message.contains("all reads denied")));
    }
    Ok(())
}

/// Receive side: EventBridge events must pass validate_received_event like
/// every other transport path; transport must not decide trust.
#[tokio::test]
async fn test_event_bridge_events_are_policy_validated_on_receive() -> Result<()> {
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    server.wait_ready().await?;
    let client_agent = BridgePolicyAgent::new();
    let client = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), client_agent.clone());

    let _conn = LocalProcessConnection::new(&client, &server).await?;
    client.wait_ready().await.unwrap();

    let ctx_s = server.context_async(DEFAULT_CONTEXT).await?;
    let ctx_c = client.context_async(DEFAULT_CONTEXT).await?;

    let pet_id = {
        let trx = ctx_s.begin();
        let pet = trx.create(&Pet { name: "bridge-validate".to_string(), age: "1".to_string() }).await?;
        let id = pet.id();
        trx.commit().await?;
        id
    };

    // Client learns the entity at its initial head (state snapshot, no events).
    let query = format!("id = '{}'", pet_id);
    let initial = ctx_c.fetch::<Pet>(query.as_str()).await?;
    assert_eq!(initial.len(), 1);
    let validate_calls_before = client_agent.validate_calls.load(Ordering::SeqCst);

    // Server advances two events; the client's re-fetch is served by a bridge.
    for age in ["2", "3"] {
        let trx = ctx_s.begin();
        ctx_s.get::<Pet>(pet_id).await?.edit(&trx)?.age()?.replace(age)?;
        trx.commit().await?;
    }
    let results = ctx_c.fetch::<Pet>(query.as_str()).await?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].age().unwrap(), "3");

    let validated = client_agent.validate_calls.load(Ordering::SeqCst) - validate_calls_before;
    assert!(validated >= 2, "both bridge events must pass validate_received_event, saw {validated} calls");

    Ok(())
}

/// Send side: events the read policy hides must not leak through a bridge.
/// The producer gives up on the bridge entirely and falls back to a state
/// snapshot. The behind-client then cannot VERIFY the snapshot's lineage
/// (verification would require the hidden event, which GetEvents also
/// filters), so it conservatively refuses to adopt and stays stale. That is
/// the intended posture: staleness is the price of redaction, and the
/// security property pinned here is that the hidden event never reaches the
/// client through any path. (Redaction-tolerant catch-up is a phase 2
/// design question for the snapshot-authority design.)
#[tokio::test]
async fn test_event_bridge_respects_read_policy_on_send() -> Result<()> {
    let server_agent = BridgePolicyAgent::new();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), server_agent.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());

    let _conn = LocalProcessConnection::new(&client, &server).await?;
    client.wait_ready().await.unwrap();

    let ctx_s = server.context_async(DEFAULT_CONTEXT).await?;
    let ctx_c = client.context_async(DEFAULT_CONTEXT).await?;

    let pet_id = {
        let trx = ctx_s.begin();
        let pet = trx.create(&Pet { name: "bridge-redact".to_string(), age: "1".to_string() }).await?;
        let id = pet.id();
        trx.commit().await?;
        id
    };

    let query = format!("id = '{}'", pet_id);
    let initial = ctx_c.fetch::<Pet>(query.as_str()).await?;
    assert_eq!(initial.len(), 1);

    // Two more server events; the first one is read-denied for peers.
    let denied_id = {
        let trx = ctx_s.begin();
        ctx_s.get::<Pet>(pet_id).await?.edit(&trx)?.age()?.replace("2")?;
        trx.commit_and_return_events().await?[0].id()
    };
    server_agent.deny_read_events.lock().unwrap().insert(denied_id.clone());
    let open_id = {
        let trx = ctx_s.begin();
        ctx_s.get::<Pet>(pet_id).await?.edit(&trx)?.age()?.replace("3")?;
        trx.commit_and_return_events().await?[0].id()
    };

    // Re-fetch: the bridge would need the denied event, so it must be
    // suppressed entirely. The snapshot fallback arrives but cannot be
    // lineage-verified without the hidden event, so the client refuses it
    // (the fetch surfaces the per-item failure) rather than adopting
    // unverifiable state.
    let refetch = ctx_c.fetch::<Pet>(query.as_str()).await;
    assert!(refetch.is_err(), "client must not silently adopt state whose lineage it cannot verify, got {refetch:?}");

    // The security property: the hidden event never reached the client, and
    // neither did the rest of the redacted window (a partial chain would
    // lose operations). The client's view of the entity is stale but honest.
    let ids: HashSet<_> = client.storage.dump_entity_events(pet_id).await?.iter().map(|e| e.payload.id()).collect();
    assert!(!ids.contains(&denied_id), "the read-denied event must not reach the client through any path");
    // The non-denied tip MAY reach the client: its verification attempt
    // fetches readable events through GetEvents, which applies policy per
    // event. What matters is that the hidden event stays hidden and the
    // unverifiable state is not adopted.
    let _ = open_id;
    assert_eq!(initial[0].age().unwrap(), "1", "the resident view remains at its last verified state");

    Ok(())
}

#[tokio::test]
async fn deferred_snapshot_reads_recheck_entity_access_and_respect_reset() -> Result<()> {
    use ankurah::{error::RetrievalError, HistoryConfig};
    use std::num::NonZeroU32;

    let agent = BridgePolicyAgent { allow_all_events: true, ..BridgePolicyAgent::new() };
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    node.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(2), skip_intervals: vec![] });
    let trx = ctx.begin();
    let id = trx.create(&Pet { name: "history".into(), age: "1".into() }).await?.id();
    trx.commit().await?;
    let pet = ctx.get::<Pet>(id).await?;
    let trx = ctx.begin();
    pet.edit(&trx)?.age()?.replace("2")?;
    let event = trx.commit_and_return_events().await?.remove(0);
    assert!(node.storage.get_snapshot(&event.id()).await?.is_some());
    let layer = pet.history().current().await?.unwrap();
    agent.deny_read_states.lock().unwrap().insert(id);
    assert!(matches!(layer.get::<Pet>().await, Err(RetrievalError::AccessDenied(_))));
    agent.deny_read_states.lock().unwrap().remove(&id);
    assert_eq!(layer.get::<Pet>().await?.age()?, "2");

    let deferred = pet.history().current().await?.unwrap();
    node.reset().await?;
    assert!(matches!(deferred.get::<Pet>().await, Err(RetrievalError::NodeHalted(_))));
    Ok(())
}

#[tokio::test]
async fn history_snapshots_and_links_cannot_skip_a_denied_ancestor() -> Result<()> {
    use ankurah::{error::RetrievalError, HistoryConfig};
    use std::num::NonZeroU32;

    let agent = BridgePolicyAgent::new();
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    node.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(2), skip_intervals: vec![NonZeroU32::new(2).unwrap()] });
    let trx = ctx.begin();
    let id = trx.create(&Pet { name: "history".into(), age: "1".into() }).await?.id();
    trx.commit().await?;
    let pet = ctx.get::<Pet>(id).await?;
    for age in ["2", "3", "4"] {
        let trx = ctx.begin();
        pet.edit(&trx)?.age()?.replace(age)?;
        let event = trx.commit_and_return_events().await?.remove(0);
        if age == "3" {
            agent.deny_read_events.lock().unwrap().insert(event.id());
        } else if age == "4" {
            let metadata = node.storage.get_events(vec![event.id()]).await?.remove(0).metadata;
            assert!(metadata.has_snapshot);
            assert_eq!(metadata.skip_links[0].generation, 2);
        }
    }
    let history = pet.history();
    assert!(matches!(history.current().await?.unwrap().get::<Pet>().await, Err(RetrievalError::AccessDenied(_))));
    assert!(matches!(history.genesis().await, Err(RetrievalError::AccessDenied(_))));
    Ok(())
}

#[tokio::test]
async fn history_checks_event_access_on_the_peer_and_in_the_local_cache() -> Result<()> {
    use ankurah::error::RetrievalError;

    let agent = BridgePolicyAgent::new();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let writer = server.context_async(DEFAULT_CONTEXT).await?;
    let trx = writer.begin();
    let id = trx.create(&Pet { name: "history".into(), age: "1".into() }).await?.id();
    let genesis = trx.commit_and_return_events().await?.remove(0);

    let local = BridgePolicyAgent::new();
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), local.clone());
    let _connection = LocalProcessConnection::new(&client, &server).await?;
    let reader = client.context_async(DEFAULT_CONTEXT).await?;
    let pet = reader.get::<Pet>(id).await?;
    agent.deny_read_events.lock().unwrap().insert(genesis.id());
    let history = pet.history();
    assert!(matches!(history.current().await, Err(RetrievalError::EventNotFound(_))));
    assert!(client.storage.dump_entity_events(id).await?.is_empty());

    agent.deny_read_events.lock().unwrap().clear();
    assert_eq!(history.genesis().await?.payload, genesis);
    let snapshot = history.current().await?.unwrap().get::<Pet>().await?;
    assert_eq!(snapshot.history().genesis().await?.payload, genesis);
    local.deny_read_events.lock().unwrap().insert(genesis.id());
    assert!(matches!(pet.history().current().await, Err(RetrievalError::AccessDenied(_))));
    assert!(matches!(snapshot.history().genesis().await, Err(RetrievalError::AccessDenied(_))));
    let edit = reader.begin();
    let pending = edit.get::<Pet>(&id).await?.read()?;
    assert!(matches!(pending.history().current().await, Err(RetrievalError::AccessDenied(_))));
    local.deny_read_events.lock().unwrap().clear();
    assert_eq!(pending.history().genesis().await?.payload, genesis);
    edit.rollback();
    Ok(())
}

/// Event retrieval addresses identities across memberships, with policy checked per event.
#[tokio::test]
async fn get_events_retrieves_identities_across_model_memberships() -> Result<()> {
    let agent = BridgePolicyAgent::new();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), agent.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    let _conn = LocalProcessConnection::new(&client, &server).await?;
    client.wait_ready().await?;

    let ctx = server.context_async(DEFAULT_CONTEXT).await?;
    let pet_event = {
        let trx = ctx.begin();
        trx.create(&Pet { name: "membership-bound".into(), age: "1".into() }).await?;
        trx.commit_and_return_events().await?.into_iter().next().expect("pet genesis event")
    };
    let album_event = {
        let trx = ctx.begin();
        trx.create(&Album { name: "other-model".into(), year: "2026".into() }).await?;
        trx.commit_and_return_events().await?.into_iter().next().expect("album genesis event")
    };
    let response = client
        .request(server.id, &DEFAULT_CONTEXT, proto::NodeRequestBody::GetEvents { event_ids: vec![pet_event.id(), album_event.id()] })
        .await?;

    match response {
        proto::NodeResponseBody::GetEvents(events) => {
            let ids: HashSet<_> = events.iter().map(|event| event.payload.id()).collect();
            assert_eq!(ids, [pet_event.id(), album_event.id()].into());
        }
        other => panic!("expected GetEvents response, got {other}"),
    }

    agent.deny_read_events.lock().unwrap().insert(pet_event.id());
    let response = client
        .request(server.id, &DEFAULT_CONTEXT, proto::NodeRequestBody::GetEvents { event_ids: vec![pet_event.id(), album_event.id()] })
        .await?;
    assert!(
        matches!(response, proto::NodeResponseBody::GetEvents(events)
        if events.len() == 1 && events[0].payload.id() == album_event.id()),
        "event-specific denial still applies"
    );

    let model = *Pet::descriptor().bind_local(&server.catalog, server.epoch())?.as_entity_id().unwrap();
    let catalog_event = server.storage.dump_entity_events(model).await?.into_iter().next().unwrap();
    agent.deny_read_events.lock().unwrap().insert(catalog_event.payload.id());
    agent.deny_reads.store(true, Ordering::SeqCst);
    let response = client
        .request(
            server.id,
            &DEFAULT_CONTEXT,
            proto::NodeRequestBody::GetEvents {
                event_ids: vec![pet_event.id(), album_event.id(), catalog_event.payload.id(), EventId::from_bytes([0xfe; 32])],
            },
        )
        .await?;
    assert!(
        matches!(response, proto::NodeResponseBody::GetEvents(events) if events == vec![catalog_event]),
        "entity denial excludes user events but cannot block catalog bootstrap"
    );

    Ok(())
}
