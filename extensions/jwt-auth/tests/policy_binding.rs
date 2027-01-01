mod common;

use ankurah_core::{error::RetrievalError, policy::ContextPolicy, storage::StorageEngine};

use ankurah::signals::Wait;
use ankurah::{
    component::{Mutable, View},
    Component, Context, EntityId, FetchArgs, Node,
};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_jwt_auth::{
    Binding, ClaimParameter, JwtAgent, JwtContext, JwtKeys, ModelPolicy, PolicyProperty, PolicyScope, ResolvedPolicyScope,
};
use ankurah_storage_sled::SledStorageEngine;
use std::{sync::Arc, time::Duration};

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct Document {
    pub owner: String,
}

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct DocumentWithEmbargo {
    pub owner: String,
    pub embargo: bool,
}

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct InvalidDocument {
    pub owner: String,
    pub embargo: Vec<u8>,
}

/// A document whose definitions are minted, in `minted_document.evpack`.
#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
#[component(mint = "minted_document.evpack")]
pub struct MintedDocument {
    #[active_type(LWW)]
    pub owner: String,
    #[active_type(LWW)]
    pub embargo: bool,
}

/// A node installs a minted component's definitions by its own authority, and tells the policy
/// agent of them in the same transaction, so that a rule set before the component's first use
/// binds to it then.
#[tokio::test]
async fn installing_a_minted_component_fills_the_pending_bindings_of_its_rules() -> anyhow::Result<()> {
    let agent = JwtAgent::new_ephemeral();
    agent.set_keys(JwtKeys::Signing(common::test_keys()));
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let config = serde_json::from_value(serde_json::json!({
        "roles": {"reader": ["read"]},
        "collections": {"minted.document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = false"}]}}
    }))?;
    agent.set_policy(&node, &config).await?;
    let root = node.context_async(JwtContext::Root).await?;
    let policy = root.fetch::<ModelPolicy>("true").await?[0].id();
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::Pending);

    let model = root.resolve_model_id::<MintedDocument>().await?;
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::AtInstallation(model));
    let properties = root.fetch::<PolicyProperty>("true").await?;
    assert_eq!(properties.len(), 2);
    assert!(properties.iter().all(|property| matches!(property.property(), Ok(Binding::AtInstallation(_)))));
    assert!(root.fetch::<PolicyScope>("true").await?[0].resolved()?.is_some(), "the rule's scope binds with its properties");
    Ok(())
}

#[tokio::test]
async fn installing_before_durable_startup_finishes_binds_stored_rules() -> anyhow::Result<()> {
    let storage = Arc::new(SledStorageEngine::new_test()?);
    let policy = {
        let agent = JwtAgent::new_ephemeral();
        agent.set_keys(JwtKeys::Signing(common::test_keys()));
        let node = Node::new_durable(storage.clone(), agent.clone());
        let config = serde_json::from_value(serde_json::json!({
            "roles": {"reader": ["read"]},
            "collections": {"minted.document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = false"}]}}
        }))?;
        agent.set_policy(&node, &config).await?;
        let root = node.context_async(JwtContext::Root).await?;
        let rule = root.fetch::<ModelPolicy>("true").await?.remove(0);
        assert_eq!(rule.model()?, Binding::Pending);
        rule.id()
    };
    let node = Node::new_durable(storage, JwtAgent::new_ephemeral());
    let root = Context::new(node.clone(), JwtContext::Root);
    let model = tokio::time::timeout(Duration::from_secs(5), root.resolve_model_id::<MintedDocument>()).await??;
    tokio::time::timeout(Duration::from_secs(5), node.wait_ready()).await??;
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::AtInstallation(model));
    Ok(())
}

#[tokio::test]
async fn local_only_uses_stored_policy_before_reconnecting_and_refreshes_on_reconnect() -> anyhow::Result<()> {
    let authority = JwtAgent::new_ephemeral();
    let keys = common::test_keys();
    authority.set_keys(JwtKeys::Signing(keys.clone()));
    let peer = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), authority.clone());
    let config = serde_json::from_value(serde_json::json!({
        "roles": {"reader": ["read"]},
        "collections": {"minted.document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = false"}]}}
    }))?;
    authority.set_policy(&peer, &config).await?;
    let root = peer.context_async(JwtContext::Root).await?;
    let tx = root.begin();
    let id = tx.create(&MintedDocument { owner: "alice".into(), embargo: false }).await?.id();
    tx.commit().await?;
    let storage = Arc::new(SledStorageEngine::new_test()?);
    let login = |user: &str| {
        let claims = common::make_claims(user, &["reader"], "reader@example.com");
        JwtContext::from_claims(claims.clone(), common::sign_token(&keys, &claims))
    };
    let local = || FetchArgs::local_only(ankurah::selection!("true"));
    {
        let node = Node::new(storage.clone(), JwtAgent::new_ephemeral());
        let _connection = LocalProcessConnection::new(&peer, &node).await?;
        let reader = node.context_async(login("alice")).await?;
        assert_eq!(reader.fetch::<MintedDocument>("true").await?[0].id(), id);
    }

    let agent = JwtAgent::new_ephemeral();
    let node = Node::new(storage, agent.clone());
    let alice = Context::new(node.clone(), login("alice"));
    let bob = Context::new(node.clone(), login("bob"));
    let all = alice.query::<ankurah::entity::Entity>("true")?;
    let rows = tokio::time::timeout(Duration::from_secs(5), alice.fetch::<MintedDocument>(local())).await??;
    assert_eq!(rows.iter().map(View::id).collect::<Vec<_>>(), [id]);
    assert!(bob.fetch::<MintedDocument>(local()).await?.is_empty());
    tokio::time::timeout(Duration::from_secs(5), all.wait_initialized()).await??;
    assert!(all.ids().contains(&id), "an early entity scan must use the stored policy");
    let reader = tokio::time::timeout(Duration::from_secs(5), node.context_async(login("alice"))).await??;
    // The optional component has no policy binding. It must not block an authorized local result.
    let query = tokio::time::timeout(Duration::from_secs(5), reader.query_wait::<(MintedDocument, Option<Document>)>("true")).await??;
    assert_eq!(query.ids(), [id]);
    assert!(node.get_durable_peers().is_empty());

    authority.set_policy(&peer, &Default::default()).await?;
    let _connection = LocalProcessConnection::new(&peer, &node).await?;
    tokio::time::timeout(Duration::from_secs(5), agent.state_handle().wait_for(|s| s.config.collections.is_empty().then_some(()))).await?;
    assert!(alice.fetch::<MintedDocument>(local()).await?.is_empty());
    Ok(())
}

/// A scope that cannot bind aborts both the minted definitions and the policy edits the
/// installation hook prepared before discovering the bad comparison.
#[tokio::test]
async fn an_invalid_scope_rolls_back_the_mint_and_its_policy_bindings() -> anyhow::Result<()> {
    let agent = JwtAgent::new_ephemeral();
    agent.set_keys(JwtKeys::Signing(common::test_keys()));
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let config = serde_json::from_value(serde_json::json!({
        "roles": {"reader": ["read"]},
        "collections": {"minted.document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = 'not-a-bool'"}]}}
    }))?;
    agent.set_policy(&node, &config).await?;
    let root = node.context_async(JwtContext::Root).await?;
    let policy = root.fetch::<ModelPolicy>("true").await?[0].id();
    let counts = node.catalog.counts();

    assert!(root.resolve_model_id::<MintedDocument>().await.is_err(), "the invalid scope must abort installation");
    assert_eq!(node.catalog.counts(), counts);
    assert!(node.catalog.model_by_label("minted.document")?.is_none());
    for header in include_str!("minted_document.evpack").lines().filter_map(|line| line.strip_prefix('[')?.strip_suffix(']')) {
        let id = EntityId::from_base64(header)?;
        assert!(matches!(node.storage.get_state(id).await, Err(RetrievalError::EntityNotFound(_))));
        assert!(node.storage.dump_entity_events(id).await?.is_empty());
    }
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::Pending);
    let properties = root.fetch::<PolicyProperty>("true").await?;
    assert_eq!(properties.len(), 2);
    assert!(properties.iter().all(|property| matches!(property.property(), Ok(Binding::Pending))));
    assert!(properties.iter().all(|property| matches!(property.value_type(), Ok(None))));
    assert!(root.fetch::<PolicyScope>("true").await?[0].resolved()?.is_none());
    assert!(root.fetch::<ResolvedPolicyScope>("true").await?.is_empty());
    assert!(root.fetch::<ClaimParameter>("true").await?.is_empty());
    Ok(())
}

/// A replica can install its compiled definitions offline without authoring policy bindings.
/// The pending rule still grants no access.
#[tokio::test]
async fn an_offline_replica_installs_its_mint_without_binding_pending_policy() -> anyhow::Result<()> {
    let durable_agent = JwtAgent::new_ephemeral();
    durable_agent.set_keys(JwtKeys::Signing(common::test_keys()));
    let peer = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), durable_agent.clone());
    let config = serde_json::from_value(serde_json::json!({
        "roles": {"reader": ["read"]},
        "collections": {"minted.document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = false"}]}}
    }))?;
    durable_agent.set_policy(&peer, &config).await?;

    let agent = JwtAgent::new_ephemeral();
    let node = Node::new(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    let connection = LocalProcessConnection::new(&peer, &node).await?;
    let context = tokio::time::timeout(Duration::from_secs(5), node.context_async(JwtContext::NoUser)).await??;
    assert!(agent.policy_ready());
    let policies = context.fetch::<ModelPolicy>("true").await?;
    let properties = context.fetch::<PolicyProperty>("true").await?;
    let scopes = context.fetch::<PolicyScope>("true").await?;
    assert_eq!(policies.len(), 1);
    assert_eq!(policies[0].model()?, Binding::Pending);
    assert_eq!(properties.len(), 2);
    assert!(properties.iter().all(|property| matches!(property.property(), Ok(Binding::Pending))));
    assert_eq!(scopes.len(), 1);
    assert!(scopes[0].resolved()?.is_none());
    let mut policy_states = Vec::new();
    for id in policies.iter().map(View::id).chain(properties.iter().map(View::id)).chain(scopes.iter().map(View::id)) {
        policy_states.push(node.storage.get_state(id).await?);
    }
    let (models, property_rows, memberships) = node.catalog.counts();

    drop(connection);
    assert!(node.get_durable_peers().is_empty());
    let model = tokio::time::timeout(Duration::from_secs(5), context.resolve_model_id::<MintedDocument>()).await??;
    assert_eq!(node.catalog.counts(), (models + 1, property_rows + 2, memberships + 2));
    for header in include_str!("minted_document.evpack").lines().filter_map(|line| line.strip_prefix('[')?.strip_suffix(']')) {
        let id = EntityId::from_base64(header)?;
        node.storage.get_state(id).await?;
        assert!(matches!(peer.storage.get_state(id).await, Err(RetrievalError::EntityNotFound(_))));
    }
    assert!(peer.catalog.model_by_label("minted.document")?.is_none());
    for before in policy_states {
        assert_eq!(node.storage.get_state(before.payload.entity_id).await?, before, "a replica must not author policy bindings");
    }
    assert!(agent.can_access_model(&vec![JwtContext::NoUser], &model).is_err());
    Ok(())
}

#[tokio::test]
async fn installation_fills_pending_bindings_and_restart_does_not_rebind() -> anyhow::Result<()> {
    let storage = Arc::new(SledStorageEngine::new_test()?);
    let agent = JwtAgent::new_ephemeral();
    let keys = common::test_keys();
    agent.set_keys(JwtKeys::Signing(keys.clone()));
    let node = Node::new_durable(storage.clone(), agent.clone());
    let config = serde_json::from_value(serde_json::json!({
        "roles": {"reader": ["read"]},
        "collections": {"document": {"read": "read", "scope": [{"filter": "owner = $jwt.sub AND embargo = false"}]}}
    }))?;
    agent.set_policy(&node, &config).await?;
    let root = node.context_async(JwtContext::Root).await?;
    let policies = root.fetch::<ModelPolicy>("true").await?;
    let policy = policies[0].id();
    assert_eq!(policies[0].model()?, Binding::Pending);

    let model = root.resolve_model_id::<Document>().await?;
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::AtInstallation(model));
    let properties = root.fetch::<PolicyProperty>("true").await?;
    let owner = properties.iter().find(|property| property.label().unwrap() == "owner").unwrap();
    let owner_id = owner.id();
    let owner_binding = owner.property()?;
    assert!(matches!(owner_binding, Binding::AtInstallation(_)));
    assert_eq!(properties.iter().find(|property| property.label().unwrap() == "embargo").unwrap().property()?, Binding::Pending);

    let claims = common::make_claims("alice", &["reader"], "alice@example.com");
    let reader = JwtContext::from_claims(claims.clone(), common::sign_token(&keys, &claims));
    let selection = ankql::ast::Predicate::member_of(model);
    let transaction = root.begin();
    let document = transaction.create(&Document { owner: "alice".into() }).await?.read()?;
    transaction.commit().await?;
    assert!(
        ContextPolicy::from_credentials(&agent, &reader).check_read(&document.id(), &document.entity().to_state()?).is_err(),
        "an unresolved restriction cannot become an unrestricted grant"
    );

    assert!(root.resolve_model_id::<InvalidDocument>().await.is_err(), "an invalid scope binding must abort its schema transaction");
    let properties = root.fetch::<PolicyProperty>("true").await?;
    assert_eq!(properties.iter().find(|property| property.label().unwrap() == "embargo").unwrap().property()?, Binding::Pending);
    assert!(node
        .catalog
        .property_by_name(
            &match model {
                ankurah::proto::ComponentId::EntityId(id) => id,
                _ => unreachable!(),
            },
            "embargo"
        )?
        .is_none());
    assert_eq!(root.resolve_model_id::<DocumentWithEmbargo>().await?, model);
    let transaction = root.begin();
    let document = transaction.create(&DocumentWithEmbargo { owner: "alice".into(), embargo: false }).await?.read()?;
    transaction.commit().await?;
    let id = document.id();
    let state = document.entity().to_state()?;
    agent
        .state_handle()
        .wait_for({
            let agent = agent.clone();
            let reader = reader.clone();
            move |_| ContextPolicy::from_credentials(&agent, &reader).check_read(&id, &state).ok()
        })
        .await;
    let scope = root.fetch::<PolicyScope>("true").await?[0].resolved()?;
    assert!(scope.is_some());
    assert_eq!(root.get::<PolicyProperty>(owner_id).await?.property()?, owner_binding, "adding a property must retain earlier bindings");
    let before_restart = ContextPolicy::from_credentials(&agent, &reader).filter_predicate(selection.clone())?;
    drop(root);
    drop(node);
    drop(agent);

    let agent = JwtAgent::new_ephemeral();
    let node = Node::new_durable(storage, agent.clone());
    let root = node.context_async(JwtContext::Root).await?;
    assert_eq!(ContextPolicy::from_credentials(&agent, &reader).filter_predicate(selection)?, before_restart);
    assert_eq!(root.get::<ModelPolicy>(policy).await?.model()?, Binding::AtInstallation(model));
    assert_eq!(root.get::<PolicyProperty>(owner_id).await?.property()?, owner_binding);
    assert_eq!(
        root.fetch::<PolicyScope>("true").await?[0].resolved()?.map(|reference| reference.id()),
        scope.map(|reference| reference.id())
    );
    Ok(())
}
