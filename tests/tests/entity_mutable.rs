//! Edits by property ID share a transaction with ordinary component edits.

mod component_fixture;
use component_fixture::*;

use ankurah::{
    error::{MutationError, RetrievalError},
    property::PropertyAccessError,
    signals::Subscribe,
    BuiltinActiveValue, Component, EntityId, EntitySnapshot, EntityView, LWWValue, Mutable, PropertyId, Value, View,
};

#[derive(Component, Debug)]
struct Draft {
    #[active_type(LWW)]
    #[property(id = "XsxRqfMhnoMmxg004Zp0K2AX22M-3nJO7AeWeUyNAVA")]
    project: Option<String>,
    #[active_type(LWW)]
    comment: Option<String>,
    #[active_type(YrsString)]
    text: Option<String>,
}

fn field(entity: &EntityView, name: &str) -> anyhow::Result<PropertyId> {
    for property in entity.properties_by_component()?.into_iter().flat_map(|c| c.properties) {
        if property.name()? == name {
            return Ok(property.id);
        }
    }
    anyhow::bail!("missing property {name}")
}

#[tokio::test]
async fn typed_and_dynamic_edits_share_one_snapshot_and_commit_together() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let task = f.ctx.get::<TaskView>(f.id("ada")).await?;
    let entity = task.cast::<EntityView>()?;
    let original = entity.to_model()?;
    let project = PropertyId::EntityId(EntityId::from_base64(PROJECT)?);
    let title = field(&entity, "title")?;
    assert_eq!(original.memberships.len(), 2);
    assert_eq!(original.properties.len(), 6, "one shared project and two independent notes");

    let trx = f.ctx.begin();
    let mutable = entity.edit(&trx)?;
    let pending = mutable.read()?;
    let typed = task.edit(&trx)?;
    let BuiltinActiveValue::LWW(LWWValue::String(name)) = mutable.get(project)? else { panic!("expected a required string") };
    name.set(&"zeus".into())?;
    let BuiltinActiveValue::YrsString(text) = mutable.get(title)? else { panic!("expected collaborative text") };
    text.insert(0, "ready to ")?;
    assert_eq!(typed.read()?.title()?, "ready to ship");
    assert_eq!(pending.cast::<AssignmentView>()?.project()?, "zeus");
    typed.title()?.replace("approve")?;
    assert_eq!(text.value().as_deref(), Some("approve"));
    assert_eq!(entity.to_model()?, original);
    trx.commit().await?;

    assert_eq!(task.title()?, "approve");
    assert_eq!(task.project()?, "zeus");
    assert_eq!(pending.to_model()?, entity.to_model()?);
    assert_eq!(original.properties[&project], Some(Value::String("atlas".into())));
    Ok(())
}

#[tokio::test]
async fn register_optionality_is_fixed_at_lookup() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let trx = f.ctx.begin();
    let id = trx.create(&Draft { project: None, comment: Some("hello".into()), text: Some("note".into()) }).await?.id();
    let mutable = trx.get::<EntitySnapshot>(&id).await?;
    let pending = mutable.read()?;
    let before = pending.to_model()?;
    let project = field(&pending, "project")?;
    let comment = field(&pending, "comment")?;
    let text = field(&pending, "text")?;
    let unrelated = field(&f.ctx.get::<EntityView>(f.id("done")).await?, "closed_at")?;
    let BuiltinActiveValue::LWW(LWWValue::OptionalString(previous)) = mutable.get(project)? else { panic!("expected an optional project") };
    assert!(matches!(mutable.get(text)?, BuiltinActiveValue::YrsString(_)));
    for id in [PropertyId::Id, unrelated] {
        assert!(matches!(mutable.get(id), Err(MutationError::UndeclaredProperty(p)) if p == id));
    }
    let BuiltinActiveValue::LWW(LWWValue::OptionalString(comment)) = mutable.get(comment)? else { panic!("expected an optional string") };
    assert_eq!(pending.to_model()?, before);

    // Task requires the shared project. Only a new lookup sees that requirement.
    let task = mutable.add_components(task("open", "ship")).await?;
    assert!(matches!(mutable.get(project)?, BuiltinActiveValue::LWW(LWWValue::String(_))));
    assert_eq!(task.read()?.project()?, "atlas");
    previous.set(&None)?;
    assert_eq!(pending.cast::<DraftView>()?.project()?, None);

    // A lookup scoped to Draft still returns an optional accessor.
    let draft = f.ctx.resolve_model_id::<Draft>().await?;
    assert!(matches!(mutable.get_with::<BuiltinActiveValue>(project, Some(&[])), Err(MutationError::UndeclaredProperty(_))));
    let BuiltinActiveValue::LWW(LWWValue::OptionalString(scoped)) = mutable.get_with(project, Some(&[draft]))? else {
        panic!("Draft's project is optional")
    };
    scoped.set(&Some("atlas".into()))?;
    comment.set(&None)?;
    assert_eq!(pending.cast::<DraftView>()?.comment()?, None);
    trx.commit().await?;
    assert_eq!(f.ctx.get::<DraftView>(id).await?.comment()?, None);
    Ok(())
}

#[tokio::test]
async fn rollback_restores_views_and_closes_the_mutable() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let entity = f.ctx.get::<EntityView>(f.id("ada")).await?;
    let trx = f.ctx.begin();
    let mutable = entity.edit(&trx)?.into_core();
    let pending = mutable.read()?;
    let project = field(&pending, "project")?;
    let BuiltinActiveValue::LWW(LWWValue::String(name)) = mutable.get(project)? else { panic!("expected a required string") };
    name.set(&"discard".into())?;
    assert_ne!(pending.to_model()?, entity.to_model()?);
    assert!(
        matches!(pending.edit(&f.ctx.begin()), Err(RetrievalError::PropertyAccessError(e)) if matches!(*e, PropertyAccessError::Uncommitted))
    );
    trx.rollback();
    assert_eq!(pending.to_model()?, entity.to_model()?);
    assert!(matches!(name.set(&"late".into()), Err(PropertyAccessError::TransactionClosed)));
    assert!(matches!(mutable.get(project), Err(MutationError::PropertyAccessError(PropertyAccessError::TransactionClosed))));
    let other = Fixture::new().await?;
    assert!(matches!(entity.edit(&other.ctx.begin()), Err(RetrievalError::MutationError(e)) if matches!(*e, MutationError::ForeignEntity)));
    Ok(())
}

#[tokio::test]
async fn a_rolled_back_creation_cannot_be_read_or_recast() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let trx = f.ctx.begin();
    let typed = trx.create(&Closure { closed_at: 1 }).await?;
    let view = typed.read()?.cast::<EntityView>()?;
    let mutable = view.edit(&trx)?.into_core();
    trx.rollback();
    assert!(matches!(view.to_model(), Err(PropertyAccessError::TransactionClosed)));
    assert!(matches!(mutable.read(), Err(RetrievalError::PropertyAccessError(e)) if matches!(*e, PropertyAccessError::TransactionClosed)));
    assert!(view.cast::<EntityView>().is_err());
    Ok(())
}

#[tokio::test]
async fn a_custom_registry_can_override_one_accessor_and_keep_the_others() -> anyhow::Result<()> {
    use ankurah::property::{ActiveProperty, ActiveValueRegistry, ActiveValues, YrsStringMut};
    use std::sync::LazyLock;

    enum AppValue {
        BuiltIn(BuiltinActiveValue),
        Text(YrsStringMut<String>),
    }

    impl ActiveValues for AppValue {
        fn open(property: ActiveProperty<'_>) -> Result<Self, MutationError> {
            static REGISTRY: LazyLock<ActiveValueRegistry<AppValue>> = LazyLock::new(|| {
                let mut registry = ActiveValueRegistry::empty();
                registry.register(AppValue::Text);
                registry
            });
            REGISTRY.open_or_else(property, |p| BuiltinActiveValue::open(p).map(Self::BuiltIn))
        }
    }

    let f = Fixture::new().await?;
    let task = f.ctx.get::<EntityView>(f.id("ada")).await?;
    let trx = f.ctx.begin();
    let mutable = task.edit(&trx)?;
    let title = field(&task, "title")?;
    let project = field(&task, "project")?;
    let AppValue::Text(text) = mutable.get_with::<AppValue>(title, None)? else { panic!("expected text") };
    assert!(matches!(mutable.get_with(project, None)?, AppValue::BuiltIn(BuiltinActiveValue::LWW(_))));

    let (tx, rx) = std::sync::mpsc::channel();
    let pending = mutable.read()?;
    let _subscription = pending.subscribe(move |view: EntityView| tx.send(view.property_value(&title).unwrap()).unwrap());
    text.insert(0, "ready to ")?;
    assert_eq!(rx.try_recv()?, Some(Value::String("ready to ship".into())));
    assert_eq!(task.property_value(&title)?, Some(Value::String("ship".into())));
    Ok(())
}
