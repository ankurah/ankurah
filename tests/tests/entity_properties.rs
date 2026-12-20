//! Read property values and catalog definitions without knowing an entity's component types.

mod common;
mod component_fixture;
use component_fixture::*;

use ankurah::entity::{ComponentProperties, EntityProperty, EntityView};
use ankurah::policy::DEFAULT_CONTEXT;
use ankurah::{
    error::MutationError, proto::NodeMessage, BuiltinActiveValue, Component, ComponentId, EntityId, LWWValue, PropertyId, Value,
};
use common::{durable_sled_setup, ephemeral_sled_setup, GatedConnection};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Component, Debug)]
struct Review {
    verdict: Option<String>,
}

fn text(value: &str) -> Option<Value> { Some(Value::String(value.into())) }

/// Shared properties appear under both components. An unset property still has its definition.
#[tokio::test]
async fn an_entity_lists_its_components_with_their_properties() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    f.add("ada", &Review { verdict: None }).await?;
    let ada = f.ctx.get::<EntityView>(f.id("ada")).await?;

    let components = ada.properties_by_component()?;
    let mut groups = BTreeMap::new();
    for component in &components {
        let row = component.definition.as_ref().unwrap();
        assert_eq!(component.id, ComponentId::EntityId(row.id()));
        assert!(groups.insert(component.label()?, component).is_none());
    }
    assert_eq!(groups.len(), 3);
    let (assignment, review, task) = (groups["assignment"], groups["review"], groups["task"]);
    assert_eq!(assignment.id, f.ctx.resolve_model_id::<Assignment>().await?);
    assert_eq!(assignment.name()?, "Assignment");

    assert_fields(&assignment.properties, &[("assignee", text("ada")), ("note", text("assignment note ada")), ("project", text("atlas"))])?;
    assert_fields(&review.properties, &[("verdict", None)])?;
    assert_fields(
        &task.properties,
        &[("note", text("task note ship")), ("project", text("atlas")), ("status", text("open")), ("title", text("ship"))],
    )?;

    let project = PropertyId::EntityId(EntityId::from_base64(PROJECT)?);
    let shared = |group: &ComponentProperties| group.properties.iter().find(|p| p.id == project).unwrap().definition.clone().unwrap();
    let definition = shared(assignment);
    assert_eq!(definition, shared(task));
    assert_eq!(definition.backend()?, "lww");

    // The flat list contains one shared project and two distinct notes.
    let properties = ada.properties()?;
    assert_eq!(properties.iter().filter(|p| p.id == project).count(), 1);
    let notes: BTreeSet<_> = properties.iter().filter(|p| p.name().as_deref() == Ok("note")).map(|p| p.id).collect();
    assert_eq!(notes.len(), 2);
    let held: BTreeMap<_, _> = ada.values()?.into_iter().collect();
    assert_eq!(properties.len(), held.len());
    assert_eq!(properties.into_iter().map(|p| (p.id, p.value)).collect::<BTreeMap<_, _>>(), held);
    Ok(())
}

/// The `project` catalog row gets its names from the system schema.
#[tokio::test]
async fn a_catalog_row_is_named_by_its_system_component() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let ComponentId::EntityId(task) = f.ctx.resolve_model_id::<Task>().await? else { panic!("Task is a registered component") };
    let row = f.ctx.get::<EntityView>(EntityId::from_base64(PROJECT)?).await?;

    let expected = [
        ("backend", text("lww")),
        ("minted_for", Some(Value::Ref(task))),
        ("name", text("project")),
        ("target_model", None),
        ("value_type", text("string")),
    ];
    let mut properties = row.properties()?;
    assert!(properties.iter().all(|p| p.definition.is_none()));
    assert!(properties[0].load_definition(&f.ctx).await?.is_none());
    assert_fields(&properties, &expected)?;
    let [mut group] = row.properties_by_component()?.try_into().unwrap();
    assert!(group.definition.is_none());
    assert!(group.load_definition(&f.ctx).await?.is_none());
    assert_eq!(group.label()?, "_ankurah_property");
    assert_eq!(group.name()?, "_ankurah_property");
    assert_fields(&group.properties, &expected)?;
    Ok(())
}

/// An entity can arrive before its catalog rows. Only explicit lookups should contact the peer.
#[tokio::test]
async fn a_peer_can_inspect_and_edit_a_late_registered_property() -> anyhow::Result<()> {
    let durable = durable_sled_setup().await?;
    let ephemeral = ephemeral_sled_setup().await?;
    let hold = Arc::new(AtomicBool::new(false));
    let gated = hold.clone();
    let (_connection, gate) = GatedConnection::new(&durable, &ephemeral, move |message| {
        gated.load(Ordering::Relaxed) && matches!(message, NodeMessage::Update { .. })
    })
    .await;
    let ctx = ephemeral.context_async(DEFAULT_CONTEXT).await?;
    hold.store(true, Ordering::Relaxed);
    let source = durable.context_async(DEFAULT_CONTEXT).await?;
    let trx = source.begin();
    let closure = trx.create(&Closure { closed_at: 5 }).await?.id();
    trx.commit().await?;
    let closure = ctx.get::<EntityView>(closure).await?;

    assert!(ephemeral.catalog.model_by_label("records.closure")?.is_none());
    let [mut field] = closure.properties()?.try_into().unwrap();
    let [mut group] = closure.properties_by_component()?.try_into().unwrap();
    assert!(field.definition.is_none());
    assert!(group.definition.is_none());
    assert!(group.properties.is_empty());
    assert_eq!(field.value, Some(Value::I64(5)));
    assert_eq!(closure.property_value(&field.id)?, field.value);
    assert!(closure.has_membership(&group.id));

    let trx = ctx.begin();
    let mutable = closure.edit(&trx)?;
    assert!(matches!(mutable.get(field.id), Err(MutationError::UndeclaredProperty(_))));
    field.load_definition(&ctx).await?;
    group.load_definition(&ctx).await?;
    assert_eq!(field.name()?, "closed_at");
    assert_eq!(group.label()?, "records.closure");
    assert_eq!(group.name()?, "Closure");
    assert!(group.properties.is_empty());
    hold.store(false, Ordering::Relaxed);
    gate.release_held(&ephemeral).await;
    let BuiltinActiveValue::LWW(LWWValue::I64(time)) = mutable.get(field.id)? else { panic!("expected a timestamp") };
    time.set(&9)?;
    trx.commit().await?;
    assert_eq!(source.get::<ClosureView>(closure.id()).await?.closed_at()?, 9);
    Ok(())
}

/// These fixtures have unique names within each group. Order is immaterial.
fn assert_fields(properties: &[EntityProperty], expected: &[(&str, Option<Value>)]) -> anyhow::Result<()> {
    let mut fields = BTreeMap::new();
    for property in properties {
        assert!(fields.insert(property.name()?, &property.value).is_none());
    }
    assert_eq!(fields.len(), expected.len());
    for (name, value) in expected {
        assert_eq!(fields[*name], value, "{name}");
    }
    Ok(())
}
