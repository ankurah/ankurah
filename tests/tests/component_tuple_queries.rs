//! A typed query over a tuple of views, `ctx.fetch::<(Task, Assignment)>(..)`: its matches belong to
//! every required component in the tuple, it filters and sorts by their properties, and a live query follows both.
//! Optional views reflect membership without restricting the matches.

mod component_fixture;
use component_fixture::*;

use ankurah::changes::{ChangeKind, ChangeSet};
use ankurah::error::RetrievalError;
use ankurah::signals::{Peek, Subscribe};
use ankurah::{EntityId, View};
use std::sync::{Arc, Mutex};

/// `status` is Task's and `assignee` is Assignment's; neither needs a qualifier in a tuple holding both.
#[tokio::test]
async fn bare_names_filter_across_the_components_of_a_tuple() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let pairs: Vec<(TaskView, AssignmentView)> = f.ctx.fetch::<(Task, Assignment)>("status = 'open' AND assignee = 'ada'").await?;
    assert_eq!(f.names(pairs.iter().map(|(task, _)| task.id())), ["ada"]);
    let (task, assignment) = &pairs[0];
    assert_eq!((task.title()?, assignment.assignee()?), ("ship".to_owned(), "ada".to_owned()));
    assert_eq!(task.entity(), assignment.entity(), "both views hold the same entity");

    // Every component is required: the stray Assignment is no Task, and the unassigned Task has no Assignment.
    assert_eq!(f.fetch_pairs("assignee = 'ada'").await?, ["ada", "done"]);
    assert_eq!(f.names(f.ctx.fetch::<Assignment>("assignee = 'ada'").await?.iter().map(View::id)), ["ada", "done", "stray"]);
    assert_eq!(f.fetch_pairs("status = 'open'").await?, ["ada", "bob"]);

    let (task, _, _) = f.ctx.fetch_one::<(Task, Assignment, Closure)>(("closed_at = ? AND assignee = ?", 5, "ada")).await?.unwrap();
    assert_eq!(f.name(task.id()), "done");
    let nested = f.ctx.fetch::<((Task, Assignment), Closure)>("closed_at = 5 AND assignee = 'ada'").await?;
    assert_eq!(f.names(nested.iter().map(|((task, _), _)| task.id())), ["done"]);
    Ok(())
}

/// ORDER BY takes a property of the tuple's second component, in a fetch and in a live query, which places
/// an entity that comes to match by that property.
#[tokio::test]
async fn order_by_a_property_of_the_second_component() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    assert_eq!(f.fetch_pairs_in_order("status = 'open' ORDER BY assignee").await?, ["ada", "bob"]);
    assert_eq!(f.fetch_pairs_in_order("status = 'open' ORDER BY assignee DESC").await?, ["bob", "ada"]);

    let live = f.ctx.query_wait::<(Task, Assignment)>(("status = ? ORDER BY assignee", "open")).await?;
    assert_eq!(f.ordered(live.peek().iter().map(|(task, _)| task.id())), ["ada", "bob"]);
    f.add("unassigned", &assignment("abe")).await?;
    assert_eq!(f.ordered(live.peek().iter().map(|(task, _)| task.id())), ["unassigned", "ada", "bob"]);
    Ok(())
}

/// A live tuple query gains an entity when the second component is added to it, loses it when a value of
/// either component stops matching, and its views follow changes to properties of either component.
#[tokio::test]
async fn a_live_tuple_query_follows_both_components() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let open = f.ctx.query_wait::<(Task, Assignment)>("status = 'open'").await?;
    let open_to_ada = f.ctx.query_wait::<(Task, Assignment)>("status = 'open' AND assignee = 'ada'").await?;
    assert_eq!((f.names(open.ids()), f.names(open_to_ada.ids())), (vec!["ada", "bob"], vec!["ada"]));

    f.add("unassigned", &assignment("ada")).await?;
    assert_eq!(f.names(open.ids()), ["ada", "bob", "unassigned"], "gains a Task when Assignment is added to it");
    assert_eq!(f.names(open_to_ada.ids()), ["ada", "unassigned"]);

    f.edit::<Task>("ada", |task| Ok(task.status()?.replace("done")?)).await?;
    assert_eq!(f.names(open_to_ada.ids()), ["unassigned"], "loses it when a Task value stops matching");

    f.edit::<Assignment>("unassigned", |assignment| Ok(assignment.assignee()?.replace("bob")?)).await?;
    assert!(open_to_ada.ids().is_empty(), "loses it when an Assignment value stops matching");

    f.edit::<Assignment>("unassigned", |assignment| Ok(assignment.assignee()?.replace("ada")?)).await?;
    f.edit::<Task>("unassigned", |task| Ok(task.title()?.replace("triaged")?)).await?;
    let pairs = open_to_ada.peek();
    let [(task, assignment)] = pairs.as_slice() else { panic!("expected one match, got {}", pairs.len()) };
    assert_eq!((f.name(task.id()), task.title()?, assignment.assignee()?), ("unassigned", "triaged".into(), "ada".into()));
    Ok(())
}

#[tokio::test]
async fn only_required_components_restrict_the_matches() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let rows: Vec<(TaskView, AssignmentView, Option<ClosureView>)> =
        f.ctx.fetch::<(Task, Assignment, Option<Closure>)>(("assignee = ? ORDER BY title", "ada")).await?;
    // The stray Assignment lacks Task. Only the done Task has a Closure.
    let [(done, _, Some(closure)), (ada, _, None)] = rows.as_slice() else { panic!("unexpected matches: {rows:?}") };
    assert_eq!((f.name(done.id()), f.name(ada.id()), closure.closed_at()?), ("done", "ada", 5));
    assert_eq!(closure.entity(), done.entity());

    // Moving the optional component to the front leaves the required memberships unchanged.
    let nested = f.ctx.fetch::<(Option<Closure>, (Task, Assignment))>("true").await?;
    assert_eq!(f.names(nested.iter().map(|(_, (task, _))| task.id())), ["ada", "bob", "done"]);
    let unassigned = f.ctx.fetch::<(Task, Option<Assignment>)>("assignee IS NULL").await?;
    assert!(matches!(unassigned.as_slice(), [(task, None)] if task.id() == f.id("unassigned")));
    Ok(())
}

#[tokio::test]
async fn only_missing_membership_yields_none() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let id = f.id("unassigned");
    let (task, assigned) = f.ctx.get::<(Task, Option<Assignment>)>(id).await?;
    assert!(assigned.is_none());
    assert!(matches!(f.ctx.get::<(Task, Assignment)>(id).await, Err(RetrievalError::MissingComponent { .. })));
    let absent = f.ctx.get::<Option<Task>>(EntityId::random()).await;
    assert!(matches!(absent, Err(RetrievalError::EntityNotFound(_))));

    // A cast cannot bind a new component. A query binds it even when every result will lack it.
    let unbound = task.cast::<Option<PinView>>();
    assert!(matches!(&unbound, Err(RetrievalError::UnboundDeclaration { label }) if label == "pin"), "{unbound:?}");
    let pins = f.ctx.query_wait::<(Task, Option<Pin>)>("status = 'done' AND owner IS NULL").await?;
    assert!(matches!(pins.peek().as_slice(), [(task, None)] if task.id() == f.id("done")));
    Ok(())
}

#[tokio::test]
async fn gaining_an_optional_component_updates_the_existing_match() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let live = f.ctx.query_wait::<(Task, Option<Assignment>)>("status = 'open' ORDER BY title").await?;
    let id = f.id("unassigned");
    assert!(matches!(live.resultset().by_id(&id), Some((_, None))));
    let heard = Arc::new(Mutex::new(Vec::new()));
    let _subscription = live.subscribe({
        let heard = heard.clone();
        move |changes: ChangeSet<(TaskView, Option<AssignmentView>)>| {
            for change in &changes.changes {
                let (task, assignment) = change.entity();
                heard.lock().unwrap().push((task.id(), change.kind(), assignment.is_some()));
            }
        }
    });
    f.add("unassigned", &assignment("cy")).await?;
    assert_eq!(*heard.lock().unwrap(), [(id, ChangeKind::Update, true)]);
    assert_eq!(f.ordered(live.ids()), ["bob", "ada", "unassigned"]);
    let (_, Some(assigned)) = live.resultset().by_id(&id).unwrap() else { panic!("missing Assignment") };
    assert_eq!(assigned.assignee()?, "cy");
    Ok(())
}

#[tokio::test]
async fn an_all_optional_projection_needs_no_implicit_membership() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let selection = "task::status = 'open'";
    let rows = f.ctx.fetch::<Option<Assignment>>(selection).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(f.names(rows.iter().flatten().map(View::id)), ["ada", "bob"]);
    let live = f.ctx.query_wait::<(Option<Assignment>, Option<Closure>)>(selection).await?;
    assert_eq!(f.names(live.ids()), ["ada", "bob", "unassigned"]);
    assert!(matches!(live.resultset().by_id(&f.id("unassigned")), Some((None, None))));
    f.add("unassigned", &assignment("cy")).await?;
    assert!(matches!(live.resultset().by_id(&f.id("unassigned")), Some((Some(_), None))));
    Ok(())
}
