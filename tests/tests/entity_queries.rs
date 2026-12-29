//! Entity queries can identify properties by ID, by qualifier, or through a required membership.

mod component_fixture;
use component_fixture::*;

use ankql::ast::{OrderByItem, OrderDirection, PathExpr, Predicate};
use ankurah::core::schema::catalog::SysPropertyRow;
use ankurah::error::{ComponentScopeError, RetrievalError};
use ankurah::{selection, Entity, EntityId, EntityView, PropertyId, View};

#[tokio::test]
async fn required_memberships_resolve_bare_predicates_and_sort_keys() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let task = f.ctx.resolve_model_id::<Task>().await?;
    let tasks = f.ctx.fetch::<Entity>(Predicate::from(task)).await?;
    assert_eq!(f.names(tasks.iter().map(EntityView::id)), ["ada", "bob", "done", "unassigned"]);

    let by_component = selection!("MEMBEROF({Task}) AND status = 'open' ORDER BY title");
    let by_id = selection!("status = 'open' AND MEMBEROF({task}) ORDER BY title");
    for query in [by_component, by_id] {
        let open = f.ctx.fetch::<Entity>(query).await?;
        assert_eq!(f.ordered(open.iter().map(EntityView::id)), ["bob", "ada", "unassigned"]);
    }
    Ok(())
}

#[tokio::test]
async fn sorting_by_id_needs_neither_a_membership_filter_nor_a_catalog_entry() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let [title] = f.ctx.fetch::<SysPropertyRow>("name = 'title'").await?.try_into().expect("one title property");
    let key = |id| OrderByItem { path: PathExpr::Id { property: PropertyId::from(id), subpath: vec![] }, direction: OrderDirection::Asc };
    let mut selection = ankql::parser::parse_selection("task::status = 'open'")?;
    // The missing first key leaves all rows tied. The second key orders them by title.
    selection.order_by = Some(vec![key(EntityId::from_bytes([7; 32])), key(title.id())]);
    let open = f.ctx.fetch::<Entity>(selection).await?;
    assert_eq!(f.ordered(open.iter().map(EntityView::id)), ["bob", "ada", "unassigned"]);
    Ok(())
}

#[tokio::test]
async fn a_property_id_and_a_qualified_name_work_without_a_membership_filter() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let [row] = f.ctx.fetch::<SysPropertyRow>("name = 'status'").await?.try_into().expect("one property named status");
    let predicate = ankql::parser::parse_selection("? = 'done'")?.predicate.populate([PropertyId::from(row.id())])?;
    let by_id = f.ctx.fetch::<Entity>(predicate).await?;
    let qualified = f.ctx.fetch::<Entity>("task::status = 'done'").await?;
    assert_eq!(f.names(by_id.iter().map(EntityView::id)), ["done"]);
    assert_eq!(qualified, by_id);
    Ok(())
}

#[tokio::test]
async fn a_tuple_projects_both_views_of_the_same_entity() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let assigned = f.ctx.fetch::<(Assignment, Entity)>("assignee = 'ada'").await?;
    assert_eq!(f.names(assigned.iter().map(|(_, entity)| entity.id())), ["ada", "done", "stray"]);
    assert!(assigned.iter().all(|(assignment, entity)| assignment.entity() == entity.entity()));

    // Projecting just Assignment leaves the entity's other memberships visible.
    let (_, ada) = assigned.iter().find(|(_, entity)| entity.id() == f.id("ada")).unwrap();
    assert_eq!(ada.memberships(), [f.ctx.resolve_model_id::<Task>().await?, f.ctx.resolve_model_id::<Assignment>().await?].into());

    // A lookup preserves the nested model tuple in the views it returns.
    let ((task, assignment), entity): ((TaskView, AssignmentView), EntityView) =
        f.ctx.get_cached::<((Task, Assignment), Entity)>(ada.id()).await?;
    assert_eq!(task.entity(), ada.entity());
    assert_eq!(assignment.entity(), entity.entity());
    Ok(())
}

#[tokio::test]
async fn a_live_query_receives_a_new_match() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let open = f.ctx.query_wait::<Entity>(("MEMBEROF(?) AND status = 'open'", Task)).await?;
    f.create("planned", task("open", "plan"), None, None).await?;
    assert_eq!(f.names(open.ids()), ["ada", "bob", "planned", "unassigned"]);
    Ok(())
}

#[tokio::test]
async fn fetch_and_live_query_reject_unanchored_names_and_sort_keys() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    for (selection, expected) in [
        ("status = 'open'", ComponentScopeError::Unanchored { name: "status".into() }),
        ("task::status = 'open' ORDER BY id", ComponentScopeError::UnanchoredSortKey { key: "id".into() }),
    ] {
        let fetched = f.ctx.fetch::<Entity>(selection).await.map(|_| ());
        let live = f.ctx.query::<Entity>(selection).map(|_| ());
        for result in [fetched, live] {
            assert!(matches!(&result, Err(RetrievalError::ComponentScope(error)) if *error == expected), "{selection}: {result:?}");
        }
    }
    Ok(())
}
