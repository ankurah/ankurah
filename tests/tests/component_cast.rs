//! A cast between views of one entity: `task.cast::<AssignmentView>()`.

mod component_fixture;
use component_fixture::*;

use ankurah::entity::Entity;
use ankurah::error::RetrievalError;
use ankurah::{Component, View};

/// A cast preserves the entity and requires membership in the requested component.
#[tokio::test]
async fn cast_sees_the_entity_through_another_component_it_has() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let task = f.ctx.get::<TaskView>(f.id("ada")).await?;
    let assignment: AssignmentView = task.cast()?;
    assert_eq!(assignment.assignee()?, "ada");
    assert_eq!(task.entity(), assignment.entity(), "the cast view holds the same entity");

    let views = task.cast::<(TaskView, AssignmentView)>()?;
    assert_eq!(views.0.title()?, "ship");
    assert_eq!(views.1.assignee()?, "ada");
    assert_eq!(views.0.entity(), views.1.entity());

    let closure_model = f.ctx.resolve_model_id::<Closure>().await?;
    assert!(matches!(Closure::from_entity(task.entity()), Err(RetrievalError::MissingComponent { .. })));
    assert!(matches!(
        task.cast::<(AssignmentView, ClosureView)>(),
        Err(RetrievalError::MissingComponent { entity_id, model_id }) if entity_id == task.id() && model_id == closure_model
    ));
    let missing = task.cast::<ClosureView>();
    assert!(
        matches!(missing, Err(RetrievalError::MissingComponent { entity_id, model_id }) if entity_id == task.id() && model_id == closure_model),
        "{missing:?}"
    );

    let entity: &Entity = assignment.entity();
    let back: TaskView = entity.cast(&f.ctx)?;
    assert_eq!(back.title()?, "ship");
    let (same, owner): (TaskView, AssignmentView) = entity.cast(&f.ctx)?;
    assert_eq!(same.entity(), entity);
    assert_eq!(owner.entity(), entity);
    Ok(())
}
