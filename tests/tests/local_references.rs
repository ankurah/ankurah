//! Core preserves scoped targets even when it cannot follow them.
use std::sync::Arc;

use ankurah::{
    error::RetrievalError,
    policy::DEFAULT_CONTEXT,
    types::{LocalRefScope, RefTarget, StreamId},
    Component, Node, PermissiveAgent, Ref,
};
use ankurah_storage_sled::SledStorageEngine;

#[derive(Component)]
pub struct Subject {
    name: String,
}

#[derive(Component)]
pub struct Annotation {
    subject: Ref<Subject>,
}

#[tokio::test]
async fn saved_references_preserve_the_target_and_only_fail_on_traversal() -> anyhow::Result<()> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    node.system.create().await?;
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    let local = RefTarget::Local { scope: LocalRefScope::new(), index: 7 };
    let stream = RefTarget::IdentifiedStream { id: StreamId::random(), index: 7 };

    let trx = ctx.begin();
    let id = trx.create(&Annotation { subject: Ref::from_target(local) }).await?.id();
    trx.commit().await?;

    let view = ctx.get::<AnnotationView>(id).await?;
    assert_eq!(view.subject()?.target(), local);
    assert!(matches!(view.subject()?.await, Err(RetrievalError::UnresolvedReference(t)) if t == local));

    let trx = ctx.begin();
    trx.get::<Annotation>(&id).await?.subject()?.set(&Ref::from_target(stream))?;
    trx.commit().await?;

    let updated = ctx.get::<AnnotationView>(id).await?;
    assert_eq!(updated.subject()?.target(), stream);
    assert!(matches!(updated.subject()?.await, Err(RetrievalError::UnresolvedReference(t)) if t == stream));

    // Neither representation should interfere with following ordinary IDs.
    let trx = ctx.begin();
    let subject = trx.create(&Subject { name: "restored".into() }).await?.id();
    trx.get::<Annotation>(&id).await?.subject()?.set(&Ref::new(subject))?;
    trx.commit().await?;
    assert_eq!(ctx.get::<AnnotationView>(id).await?.subject()?.await?.name()?, "restored");
    Ok(())
}

#[tokio::test]
async fn queries_match_scope_and_slot_without_following_the_reference() -> anyhow::Result<()> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    node.system.create().await?;
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    let scope = LocalRefScope::new();
    let targets = [
        RefTarget::Local { scope, index: 5 },
        RefTarget::Local { scope, index: 6 },
        RefTarget::Local { scope: LocalRefScope::new(), index: 5 },
        RefTarget::IdentifiedStream { id: StreamId::random(), index: 5 },
    ];
    let trx = ctx.begin();
    for target in targets {
        trx.create(&Annotation { subject: Ref::from_target(target) }).await?;
    }
    trx.commit().await?;
    for target in targets {
        let mut selection: ankurah::ankql::ast::Selection<ankurah::ankql::ast::Parsed> = "subject = ?".try_into()?;
        selection.predicate = selection.predicate.populate([Ref::<Subject>::from_target(target)])?;
        let matches = ctx.fetch::<AnnotationView>(selection).await?;
        assert_eq!(matches.len(), 1);
        assert_eq!(matches.iter().next().unwrap().subject()?.target(), target);
    }
    Ok(())
}
