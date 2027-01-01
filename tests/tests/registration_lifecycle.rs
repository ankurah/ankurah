//! Local mint installation and typed reads.

mod common;
use ankurah::core::error::RetrievalError;
use ankurah::proto::PropertyId;
use ankurah::BaseComponent;
use common::*;
use serde::{Deserialize, Serialize};
use std::time::Duration;

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Widget {
    pub label: String,
    pub size: i32,
}

#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Contraption {
    pub state: String,
}

async fn connected_pair(
) -> anyhow::Result<(TestNode, TestNode, LocalProcessConnection<SledStorageEngine, PermissiveAgent, SledStorageEngine, PermissiveAgent>)> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let conn = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    Ok((server, client, conn))
}

#[tokio::test]
async fn query_rejects_unknown_names_before_installation() -> anyhow::Result<()> {
    use ankql::ast::{ComparisonOperator, Expr, InfixOperator, Parsed, PathExpr, Predicate, Selection};

    let client = ephemeral_sled_setup().await?;
    let ctx = Context::new(client.clone(), DEFAULT_CONTEXT);
    assert!(client.check_ready().is_err());

    for text in [
        "bogus = 'x'",
        "label = 'x' AND bogus = 1",
        "NOT (size = 1 OR bogus = 2)",
        "bogus IS NULL",
        "size IN (1, bogus)",
        "true ORDER BY bogus",
        "widget.bogus = 'x'",
    ] {
        let selection = ankql::parser::parse_selection(text)?;
        let error = ctx.query::<Widget>(selection).err().expect("unknown fields must fail synchronously");
        assert!(error.to_string().contains("unknown property 'bogus'"), "{text}: {error}");
    }

    let unknown = Expr::<Parsed>::Path(PathExpr::simple("bogus"));
    for expr in [
        Expr::InfixExpr {
            left: Box::new(Expr::Path(PathExpr::simple("size"))),
            operator: InfixOperator::Add,
            right: Box::new(unknown.clone()),
        },
        Expr::Predicate(Predicate::IsNull(Box::new(unknown))),
    ] {
        let selection = Selection::from(Predicate::Comparison {
            left: Box::new(expr),
            operator: ComparisonOperator::Equal,
            right: Box::new(Expr::Literal(1.into())),
        });
        let error = ctx.query::<Widget>(selection).err().expect("nested expressions must validate names");
        assert!(error.to_string().contains("unknown property 'bogus'"), "{error}");
    }

    tokio::time::timeout(Duration::from_secs(5), client.wait_ready()).await??;
    assert!(client.catalog.model_by_label("widget")?.is_none());

    let query = ctx.query::<Widget>("widget.label = 'x' ORDER BY id")?;
    let error = query.update_selection("label = 'x' AND bogus = 1").expect_err("updates must also reject unknown fields");
    assert!(error.to_string().contains("unknown property 'bogus'"), "{error}");
    assert!(query.error().peek().is_none(), "a rejected update must leave the current query intact");

    tokio::time::timeout(Duration::from_secs(5), query.wait_initialized()).await??;
    assert!(client.catalog.model_by_label("widget")?.is_some());
    assert!(query.error().peek().is_none());
    assert!(query.peek().is_empty());
    Ok(())
}

#[tokio::test]
async fn query_update_before_initial_resolution_uses_latest_selection() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let ctx = server.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    trx.create(&Widget { label: "old".into(), size: 1 }).await?;
    let latest = trx.create(&Widget { label: "latest".into(), size: 2 }).await?.id();
    trx.commit().await?;

    for cache_policy in [ankurah::CachePolicy::Durable, ankurah::CachePolicy::Local, ankurah::CachePolicy::Tracked] {
        let client = ephemeral_sled_setup().await?;
        let ctx = Context::new(client.clone(), DEFAULT_CONTEXT);
        let mut args = nocache("label = 'old'")?;
        args.cache_policy = cache_policy;
        let query = ctx.query::<Widget>(args)?;
        query.update_selection("label = 'intermediate'")?;
        query.update_selection("label = 'latest'")?;

        let _conn = LocalProcessConnection::new(&server, &client).await?;
        tokio::time::timeout(Duration::from_secs(5), query.wait_durable_answered()).await??;
        assert_eq!(query.ids(), vec![latest]);
        assert_eq!(query.selection().peek().expect("resolved selection").1, 3);
        assert!(query.error().peek().is_none());
    }
    Ok(())
}

#[tokio::test]
async fn local_first_asks_a_peer_only_on_a_miss() -> anyhow::Result<()> {
    use ankurah::{selection, FetchArgs};

    let durable = durable_sled_setup().await?;
    let writer = durable.context_async(DEFAULT_CONTEXT).await?;
    let trx = writer.begin();
    let first = trx.create(&Widget { label: "first".into(), size: 1 }).await?.id();
    trx.create(&Widget { label: "second".into(), size: 2 }).await?;
    trx.commit().await?;

    let ephemeral = ephemeral_sled_setup().await?;
    let connection = LocalProcessConnection::new(&durable, &ephemeral).await?;
    let reader = ephemeral.context_async(DEFAULT_CONTEXT).await?;
    let local = || FetchArgs::local_only(selection!("true"));
    assert!(reader.fetch::<Widget>(local()).await?.is_empty());
    let rows = reader.fetch::<Widget>(FetchArgs::local_first(selection!("size = 1"))).await?;
    assert_eq!(rows[0].id(), first);

    // The peer has two matches. A local hit returns the one we already have.
    assert_eq!(reader.fetch::<Widget>(FetchArgs::local_first(selection!("true"))).await?.len(), 1);
    assert_eq!(reader.fetch::<Widget>("true").await?.len(), 2);

    drop(connection);
    assert_eq!(reader.fetch::<Widget>(local()).await?.len(), 2);
    assert!(reader.fetch::<Widget>(FetchArgs::local_only(selection!("size = 0"))).await?.is_empty());
    let miss = reader.fetch::<Widget>(FetchArgs::local_first(selection!("size = 0"))).await;
    assert!(matches!(miss, Err(RetrievalError::NoDurablePeers)));
    Ok(())
}

#[tokio::test]
async fn default_fetch_requires_a_durable_peer_even_after_success() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let writer = server.context_async(DEFAULT_CONTEXT).await?;
    let trx = writer.begin();
    let id = trx.create(&Widget { label: "cached".into(), size: 1 }).await?.id();
    trx.commit().await?;

    let client = ephemeral_sled_setup().await?;
    let connection = LocalProcessConnection::new(&server, &client).await?;
    let reader = client.context_async(DEFAULT_CONTEXT).await?;
    let rows = reader.fetch::<Widget>("true").await?;
    assert_eq!(rows.iter().map(|row| row.id()).collect::<Vec<_>>(), vec![id]);
    assert!(reader.fetch::<Widget>("size = 0").await?.is_empty());
    drop(connection);

    for selection in ["true", "size = 0"] {
        let error = reader.fetch::<Widget>(selection).await.unwrap_err();
        assert!(matches!(error, RetrievalError::NoDurablePeers), "{error:?}");
    }
    Ok(())
}

#[tokio::test]
async fn direct_get_allows_edit() -> anyhow::Result<()> {
    let (server, client_a, _conn_a) = connected_pair().await?;

    let ctx_a = client_a.context_async(DEFAULT_CONTEXT).await.unwrap();
    let id = {
        let trx = ctx_a.begin();
        let c = trx.create(&Contraption { state: "raw".into() }).await?;
        let id = c.id();
        trx.commit().await?;
        id
    };

    // Client B never creates: it gets and edits only.
    let client_b = ephemeral_sled_setup().await?;
    let _conn_b = LocalProcessConnection::new(&server, &client_b).await?;
    client_b.wait_ready().await?;
    let ctx_b = client_b.context_async(DEFAULT_CONTEXT).await.unwrap();

    let view = ctx_b.get::<Contraption>(id).await?;

    let trx = ctx_b.begin();
    view.edit(&trx)?.state()?.replace("polished")?;
    trx.commit().await?;

    Ok(())
}

#[tokio::test]
async fn transaction_get_supports_field_access() -> anyhow::Result<()> {
    let (server, client_a, _conn_a) = connected_pair().await?;
    let ctx_a = client_a.context_async(DEFAULT_CONTEXT).await.unwrap();
    let id = {
        let trx = ctx_a.begin();
        let entity = trx.create(&Contraption { state: "ready".into() }).await?;
        let id = entity.id();
        trx.commit().await?;
        id
    };

    let client_b = ephemeral_sled_setup().await?;
    let _conn_b = LocalProcessConnection::new(&server, &client_b).await?;
    client_b.wait_ready().await?;
    let ctx_b = client_b.context_async(DEFAULT_CONTEXT).await.unwrap();
    let trx = ctx_b.begin();
    let entity = trx.get::<Contraption>(&id).await?;

    assert_eq!(entity.state()?.value().as_deref(), Some("ready"));
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stars(i64);

impl ankurah::Property for Stars {
    const VALUE_TYPE: &'static str = "i64";
    fn into_value(&self) -> Result<Option<ankurah::value::Value>, ankurah::property::PropertyError> {
        Ok(Some(ankurah::value::Value::I64(self.0)))
    }
    fn from_value(value: Option<ankurah::value::Value>) -> Result<Self, ankurah::property::PropertyError> {
        match value {
            Some(ankurah::value::Value::I64(v)) => Ok(Stars(v)),
            Some(other) => Err(ankurah::property::PropertyError::InvalidVariant { given: other, ty: "Stars".to_owned() }),
            None => Err(ankurah::property::PropertyError::Missing),
        }
    }
}

#[derive(Component, Debug, Serialize, Deserialize)]
#[component(mint = "registration_lifecycle_review.evpack")]
pub struct Review {
    pub rating: Stars,
}

#[tokio::test]
async fn custom_property_type_declares_its_value_type() -> anyhow::Result<()> {
    // Compile-time: the schema static carries the trait-declared value_type.
    let schema = Review::descriptor();
    let field = schema.field_by_name("rating").expect("rating field in schema");
    assert_eq!(field.value_type, "i64", "hand impl declares its real wire type");
    assert_eq!(field.backend, "lww");

    let node = durable_sled_setup().await?;
    let ctx = node.context_async(DEFAULT_CONTEXT).await.unwrap();
    ctx.resolve_model_id::<Review>().await?;

    let PropertyId::EntityId(rating_id) = field.id else { unreachable!() };
    let def = node.catalog.property_by_id(&rating_id).unwrap().expect("catalog property def");
    assert_eq!(def.value_type, "i64", "the catalog stores the declared value_type as the canonical type");
    assert_eq!(def.backend, "lww");
    Ok(())
}

#[derive(Component, Debug)]
pub struct ColdCatalog {
    pub value: String,
}

#[tokio::test]
async fn catalog_lookup_waits_for_subscription_delivery() -> anyhow::Result<()> {
    use ankurah::core::schema::CatalogResolver;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };

    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let hold = Arc::new(AtomicBool::new(false));
    let gated = hold.clone();
    let reads = Arc::new(AtomicUsize::new(0));
    let observed_reads = reads.clone();
    let (_connection, gate) = GatedConnection::new(&server, &client, move |message| {
        if matches!(
            message,
            proto::NodeMessage::Response(proto::NodeResponse {
                body: proto::NodeResponseBody::Get(_) | proto::NodeResponseBody::Fetch(_),
                ..
            })
        ) {
            observed_reads.fetch_add(1, Ordering::Relaxed);
        }
        gated.load(Ordering::Relaxed) && is_query_delivery(message)
    })
    .await;
    let server_ctx = server.context_async(DEFAULT_CONTEXT).await?;
    let client_ctx = client.context_async(DEFAULT_CONTEXT).await?;
    hold.store(true, Ordering::Relaxed);

    server_ctx.resolve_model_id::<ColdCatalog>().await?;
    let schema = ColdCatalog::descriptor();
    let model = schema.id();
    let property = schema.field_by_name("value").unwrap().id;
    let proto::ComponentId::EntityId(model_id) = model else { unreachable!() };
    let PropertyId::EntityId(property_id) = property else { unreachable!() };
    assert!(client.catalog.model_by_id(&model_id)?.is_none());
    assert!(client.catalog.property_by_id(&property_id)?.is_none());
    let before = server.catalog.counts();
    let reads_before = reads.load(Ordering::Relaxed);

    let labels = async { futures_util::join!(client.catalog.get_model_label(&model), client.catalog.get_property_label(&property)) };
    futures_util::pin_mut!(labels);
    assert!(futures_util::poll!(&mut labels).is_pending(), "known IDs must wait for their catalog rows");

    hold.store(false, Ordering::Relaxed);
    gate.release_held(&client).await;
    assert_eq!(labels.await, (Some("ColdCatalog".to_owned()), Some("value".to_owned())));
    assert_eq!(reads.load(Ordering::Relaxed), reads_before, "label lookups must not issue Get or Fetch requests");

    let unknown_model = proto::ComponentId::EntityId(EntityId::from_bytes([0xfe; 32]));
    let unknown_property = PropertyId::EntityId(EntityId::from_bytes([0xfd; 32]));
    let missing =
        async { futures_util::join!(client.catalog.get_model_label(&unknown_model), client.catalog.get_property_label(&unknown_property)) };
    futures_util::pin_mut!(missing);
    assert!(futures_util::poll!(&mut missing).is_pending(), "unknown IDs should get a chance to arrive");
    assert_eq!(missing.await, (None, None), "unavailable labels should time out");
    assert_eq!(reads.load(Ordering::Relaxed), reads_before, "timed-out lookups must not issue read requests");
    assert_eq!(server.catalog.counts(), before, "lookups must not register catalog definitions");

    let trx = client_ctx.begin();
    let entity = trx.create(&ColdCatalog { value: "available after catalog delivery".into() }).await?;
    let id = entity.id();
    trx.commit().await?;
    assert_eq!(client_ctx.get::<ColdCatalog>(id).await?.value()?, "available after catalog delivery");
    Ok(())
}
