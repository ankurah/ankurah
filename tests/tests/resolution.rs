//! Catalog-backed property resolution.

mod common;
use ankql::ast::{Expr, OrderByItem, Parsed, PathExpr, Predicate, PropertyId, Resolved, Selection};
use ankurah::core::schema::resolver::resolve_selection;
use ankurah::proto::{ComponentId, EntityId};
use ankurah::{property::Json, BaseComponent, Component};
use common::*;

#[derive(Component, Debug)]
#[component(mint = "resolution_album.evpack")]
struct ResolutionAlbum {
    name: String,
    payload: Json,
}

fn first_expr(selection: &Selection<Resolved>) -> &Expr<Resolved> {
    match &selection.predicate {
        Predicate::Comparison { left, .. } => left,
        other => panic!("expected comparison, got {other:?}"),
    }
}

fn entity_id_literal() -> String { EntityId::from_bytes([1; EntityId::BYTE_LEN]).to_base64() }

fn order_property_id(item: &OrderByItem<Resolved>) -> Option<EntityId> {
    match item.path.property_id() {
        PropertyId::EntityId(id) => Some(id),
        _ => None,
    }
}

fn order_display(item: &OrderByItem<Resolved>) -> String { item.path.to_string() }

#[tokio::test]
async fn resolution_binds_names_and_fails_closed() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let collection = server.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<ResolutionAlbum>().await?;
    let name_id = common::resolved_prop(ResolutionAlbum::descriptor(), "name");
    let payload_id = common::resolved_prop(ResolutionAlbum::descriptor(), "payload");

    let resolved = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("name = 'x'")?)?;
    match first_expr(&resolved) {
        Expr::Path(ident) => {
            assert_eq!(ident.property_id(), name_id);
            assert_eq!(ident.to_string(), "name");
            assert!(ident.subpath.is_empty());
        }
        other => panic!("expected Identifier, got {other:?}"),
    }

    let resolved = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("payload.meta.genre = 'jazz'")?)?;
    match first_expr(&resolved) {
        Expr::Path(ident) => {
            assert_eq!(ident.property_id(), payload_id);
            assert_eq!(ident.subpath, vec!["meta".to_string(), "genre".to_string()]);
        }
        other => panic!("expected Identifier, got {other:?}"),
    }

    let resolved = resolve_selection(
        &collection,
        server.catalog.as_ref(),
        ankql::parser::parse_selection(&format!("id = '{}'", entity_id_literal()))?,
    )?;
    match first_expr(&resolved) {
        Expr::Path(ident) => assert_eq!(ident.property_id(), PropertyId::Id),
        other => panic!("expected the id pseudo-property to resolve to PropertyId::Id, got {other:?}"),
    }

    let resolved = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("album.name = 'x'")?)?;
    match first_expr(&resolved) {
        Expr::Path(ident) => {
            assert_eq!((ident.property_id(), ident.to_string().as_str()), (name_id, "name"))
        }
        other => panic!("expected Identifier, got {other:?}"),
    }

    let err = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("bogus = 1")?).unwrap_err();
    assert!(err.to_string().contains("bogus") && err.to_string().contains(&collection.to_string()), "got: {err}");

    Ok(())
}

#[tokio::test]
async fn order_by_resolves_fail_closed() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let collection = server.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<ResolutionAlbum>().await?;

    let known = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("true ORDER BY name")?)?;
    assert!(order_property_id(&known.order_by.as_ref().unwrap()[0]).is_some());
    let pseudo = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("true ORDER BY id")?)?;
    assert_eq!(order_property_id(&pseudo.order_by.as_ref().unwrap()[0]), None);
    let err = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("true ORDER BY bogus")?).unwrap_err();
    assert!(err.to_string().contains("bogus"), "got: {err}");

    // Programmatic selections may carry legacy collection-qualified keys.
    let qualified = Selection::<Parsed> {
        predicate: ankql::ast::Predicate::True,
        order_by: Some(vec![ankql::ast::OrderByItem {
            path: PathExpr::Named { component: None, steps: vec!["album".into(), "name".into()] },
            direction: ankql::ast::OrderDirection::Asc,
        }]),
        limit: None,
    };
    let resolved = resolve_selection(&collection, server.catalog.as_ref(), qualified)?;
    let items = resolved.order_by.expect("order_by present");
    assert_eq!(order_display(&items[0]), "name");
    assert!(order_property_id(&items[0]).is_some());

    Ok(())
}

#[tokio::test]
async fn subpath_order_keys_and_id_subpaths_are_refused() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let collection = server.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<ResolutionAlbum>().await?;

    let order = |steps: &[&str]| Selection::<Parsed> {
        predicate: ankql::ast::Predicate::True,
        order_by: Some(vec![OrderByItem {
            path: PathExpr::Named { component: None, steps: steps.iter().map(|s| s.to_string()).collect() },
            direction: ankql::ast::OrderDirection::Asc,
        }]),
        limit: None,
    };

    for steps in [&["payload", "meta"][..], &["album", "payload", "meta"][..], &["id", "x"][..], &["album", "id", "x"][..]] {
        let err = resolve_selection(&collection, server.catalog.as_ref(), order(steps)).unwrap_err();
        assert!(err.to_string().contains("unsupported subpath"), "steps {steps:?}: {err}");
    }

    let catalog_collection = ComponentId::System(proto::SystemComponent::Model);
    let err = resolve_selection(&catalog_collection, server.catalog.as_ref(), order(&["name", "x"])).unwrap_err();
    assert!(err.to_string().contains("not sortable"), "got: {err}");

    assert!(resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("payload.meta.genre = 'jazz'")?).is_ok());
    for query in ["id.foo = 'x'", "album.id.foo = 'x'"] {
        let err = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection(query)?).unwrap_err();
        assert!(err.to_string().contains("has no subfields"), "query {query:?}: {err}");
    }
    let err = resolve_selection(&catalog_collection, server.catalog.as_ref(), ankql::parser::parse_selection("id.foo = 'x'")?).unwrap_err();
    assert!(err.to_string().contains("has no subfields"), "got: {err}");

    Ok(())
}

#[tokio::test]
async fn systemize_strips_the_collection_qualifier() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let collection = ComponentId::System(proto::SystemComponent::Model);

    let resolved = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("_ankurah_model.name = 'x'")?)?;
    match first_expr(&resolved) {
        Expr::Path(ident) => {
            assert_eq!(ident.property_id(), PropertyId::System(proto::SystemProperty::Name));
            assert!(ident.subpath.is_empty());
        }
        other => panic!("expected Identifier, got {other:?}"),
    }

    let err = resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("_ankurah_model.name.x = 'y'")?)
        .unwrap_err();
    assert!(err.to_string().contains("only JSON properties support subpaths"), "got: {err}");

    let resolved = resolve_selection(
        &collection,
        server.catalog.as_ref(),
        ankql::parser::parse_selection(&format!("_ankurah_model.id = '{}'", entity_id_literal()))?,
    )?;
    match first_expr(&resolved) {
        Expr::Path(ident) => assert_eq!(ident.property_id(), PropertyId::Id),
        other => panic!("expected Identifier, got {other:?}"),
    }
    let err =
        resolve_selection(&collection, server.catalog.as_ref(), ankql::parser::parse_selection("_ankurah_model.id.x = 'y'")?).unwrap_err();
    assert!(err.to_string().contains("has no subfields"), "got: {err}");

    let order = |steps: &[&str]| Selection::<Parsed> {
        predicate: ankql::ast::Predicate::True,
        order_by: Some(vec![OrderByItem {
            path: PathExpr::Named { component: None, steps: steps.iter().map(|s| s.to_string()).collect() },
            direction: ankql::ast::OrderDirection::Asc,
        }]),
        limit: None,
    };
    let resolved = resolve_selection(&collection, server.catalog.as_ref(), order(&["_ankurah_model", "name"]))?;
    let items = resolved.order_by.expect("order_by present");
    assert_eq!(items[0].path.property_id(), PropertyId::System(proto::SystemProperty::Name));
    assert!(items[0].path.subpath.is_empty());
    let err = resolve_selection(&collection, server.catalog.as_ref(), order(&["_ankurah_model", "name", "x"])).unwrap_err();
    assert!(err.to_string().contains("not sortable"), "got: {err}");

    Ok(())
}
