//! A component in MEMBEROF filters a projection without becoming part of it.

mod component_fixture;
use component_fixture::*;

use ankurah::error::RetrievalError;
use ankurah::policy::DEFAULT_CONTEXT;
use ankurah::{fetch, selection, Component, Entity, Node, PermissiveAgent, View};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

mod music {
    mod recording {
        #[derive(ankurah::Component)]
        #[component(label = "music.playable")]
        pub struct Playable {
            pub seconds: i64,
        }
    }

    pub use recording::Playable;
}
use music::Playable;

#[derive(Component)]
struct Title {
    name: String,
}

#[tokio::test]
async fn a_component_and_its_id_select_the_same_entities() -> anyhow::Result<()> {
    let selection = selection!(memberof({Playable}) ORDER BY name);
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    let query = "MEMBEROF(?) ORDER BY name";
    // Neither component has an ID yet. The subscription binds both declarations.
    let live = ctx.query_wait::<Title>((query, Playable)).await?;
    let playable_id = ctx.resolve_model_id::<Playable>().await?;
    // An ID bound to this node is not a portable ID on the declaration.
    assert_eq!(ankql::ast::MembershipArgument::component_ref(Playable).as_id(), None);

    let trx = ctx.begin();
    let silent = trx.create(&Title { name: "Silent".into() }).await?.id();
    trx.create(&Playable { seconds: 1 }).await?;
    let b = trx.create(&(Title { name: "B".into() }, Playable { seconds: 2 })).await?.0.id();
    let a = trx.create(&(Title { name: "A".into() }, Playable { seconds: 3 })).await?.0.id();
    trx.commit().await?;

    let ids = |titles: Vec<TitleView>| titles.iter().map(View::id).collect::<Vec<_>>();
    assert_eq!(live.ids(), [a, b]);
    assert_eq!(ids(ctx.fetch::<Title>((query, Playable)).await?), [a, b]);
    assert_eq!(ids(ctx.fetch::<Title>((query, playable_id)).await?), [a, b]);
    assert_eq!(ids(ctx.fetch::<Title>(selection).await?), [a, b]);
    assert_eq!(ids(ctx.fetch::<Title>(selection!(memberof({playable_id}) ORDER BY name)).await?), [a, b]);
    assert_eq!(ids(fetch!(ctx, "MEMBEROF({}) ORDER BY name", Playable).await?), [a, b]);
    live.update_selection_wait(selection!(NOT MEMBEROF({Playable}))).await?;
    assert_eq!(live.ids(), [silent]);
    Ok(())
}

#[derive(Component)]
#[component(no_marker)]
struct Rating {
    stars: i64,
}

#[allow(non_upper_case_globals)]
const Rating: Rating = Rating { stars: 5 };

#[tokio::test]
async fn no_marker_leaves_the_value_name_free_and_keeps_id_queries() -> anyhow::Result<()> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    trx.create(&Rating).await?;
    trx.commit().await?;

    let id = ctx.resolve_model_id::<Rating>().await?;
    let rating = ctx.fetch_one::<Rating>(("MEMBEROF(?)", id)).await?.unwrap();
    assert_eq!(rating.stars()?, 5);
    Ok(())
}

#[tokio::test]
async fn membership_arguments_keep_their_position_and_scope() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let status = "open";
    let assignee = "ada";
    let task = f.ctx.resolve_model_id::<Task>().await?;
    let selection = selection!({status} AND MEMBEROF({Assignment}) AND assignee = {assignee} AND MEMBEROF({task}) ORDER BY title);
    assert_eq!(f.names(f.ctx.query_wait::<Entity>(selection).await?.ids()), ["ada"]);

    // Explicit membership makes an optional component's sort key available.
    let query = ("status = 'open' AND MEMBEROF(?) ORDER BY Assignment::assignee", Assignment);
    let live = f.ctx.query_wait::<(Task, Option<Assignment>)>(query).await?;
    assert_eq!(f.ordered(live.ids()), ["ada", "bob"]);

    // A negated membership does not become a requirement or supply a sort key.
    let pairs = f.ctx.fetch::<(Task, Assignment)>(("NOT MEMBEROF(?)", Closure)).await?;
    assert_eq!(f.names(pairs.iter().map(|(task, _)| task.id())), ["ada", "bob"]);
    let invalid = f.ctx.fetch::<Task>(("NOT MEMBEROF(?) ORDER BY assignment::assignee", Assignment)).await;
    assert!(matches!(invalid, Err(RetrievalError::ComponentScope(_))));
    Ok(())
}

#[tokio::test]
async fn typed_membership_rejects_unknown_properties_and_missing_arguments() -> anyhow::Result<()> {
    let node = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let ctx = ankurah::Context::new(node, DEFAULT_CONTEXT);
    // Requiring the projection's own declaration supplies no more names, even before binding.
    let unknown = ctx.query::<Title>(("MEMBEROF(?) AND bogus = 1", Title));
    assert!(matches!(unknown, Err(RetrievalError::Other(message)) if message.contains("bogus")));
    let missing = ctx.query::<Entity>("MEMBEROF(?)").err().expect("missing argument");
    assert!(matches!(missing, RetrievalError::ParseError(_)));
    assert!(missing.to_string().contains("MEMBEROF"));
    Ok(())
}
