//! Two nodes replicate over iroh, then exchange an echo on a separate connection between the same endpoints.

use ankurah::{policy::DEFAULT_CONTEXT, Component, Node, PermissiveAgent};
use ankurah_connector_iroh::{IrohClient, IrohServer, ALPN};
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;
use iroh::{
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler, Router},
    Endpoint,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[tokio::test]
async fn replicate_and_echo() -> Result<()> {
    // Server
    let durable = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    durable.wait_ready().await?;
    let server_endpoint = local_endpoint().await?;
    let router = Router::builder(server_endpoint.clone())
        .accept(ALPN, IrohServer::new(durable.clone()))
        .accept(b"example/echo/0", Echo)
        .spawn();

    // Share this address with the client, for example through your application's configuration.
    let server_addr = router.endpoint().addr();

    // Client
    let ephemeral = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let client_endpoint = local_endpoint().await?;
    let client = IrohClient::new(ephemeral.clone(), client_endpoint.clone(), server_addr);
    client.wait_connected().await?;
    ephemeral.wait_ready().await?;

    let durable_context = durable.context(DEFAULT_CONTEXT)?;
    let ephemeral_context = ephemeral.context(DEFAULT_CONTEXT)?;
    let trx = durable_context.begin();
    let first = trx
        .create(&Album {
            year: "1969".into(),
            name: "Abbey Road".into(),
        })
        .await?
        .id();
    trx.commit().await?;

    // Withhold the second ID until an independent exchange on this very
    // connection has finished. The first reply must precede both half-closes.
    use futures_util::{stream, StreamExt};
    let (unblock, wait) = tokio::sync::oneshot::channel();
    let mut unblock = Some(unblock);
    let ids = stream::once(async { first }).chain(stream::once(async { wait.await.unwrap() }));
    let mut count = 0;
    let read = ephemeral.get_stream(durable.id, &DEFAULT_CONTEXT, ids, |result| {
        count += 1;
        assert!(matches!(result, ankurah_proto::GetResult::Found(state) if state.payload.entity_id == first));
        let gate = unblock.take();
        let context = &ephemeral_context;
        async move {
            if let Some(gate) = gate {
                assert_eq!(context.fetch::<Album>("name = 'Abbey Road'").await.unwrap().len(), 1);
                gate.send(first).unwrap();
            }
            Ok(())
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(20), read).await??;
    assert_eq!(count, 2);

    let albums = ephemeral_context.fetch::<Album>("name = 'Abbey Road'").await?;
    assert_eq!(albums.len(), 1);
    assert_eq!(albums[0].name()?, "Abbey Road");

    let trx = ephemeral_context.begin();
    trx.create(&Album {
        year: "1970".into(),
        name: "Let It Be".into(),
    })
    .await?;
    trx.commit().await?;

    let albums = durable_context.fetch::<Album>("name = 'Let It Be'").await?;
    assert_eq!(albums.len(), 1);
    assert_eq!(albums[0].name()?, "Let It Be");

    // The same endpoints carry the application's protocol on a separate connection.
    let echo = client_endpoint
        .connect(server_endpoint.addr(), b"example/echo/0")
        .await?;
    let (mut send, mut receive) = echo.open_bi().await?;
    send.write_all(b"hello").await?;
    send.finish()?;
    assert_eq!(receive.read_to_end(64).await?, b"hello");
    echo.close(0u32.into(), b"done");
    Ok(())
}

#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Album {
    pub name: String,
    pub year: String,
}

// Keep this example on loopback. A real program can use Endpoint::bind(presets::N0).await?
// for relays and address lookup, and persist its secret key if it needs a stable endpoint id.
async fn local_endpoint() -> Result<Endpoint> {
    use iroh::endpoint::{presets, PortmapperConfig};
    Ok(Endpoint::builder(presets::Minimal)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?
        .portmapper_config(PortmapperConfig::Disabled)
        .bind()
        .await?)
}

#[derive(Debug)]
struct Echo;

impl ProtocolHandler for Echo {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let (mut send, mut receive) = connection.accept_bi().await?;
        let message = receive.read_to_end(64).await.map_err(AcceptError::from_err)?;
        send.write_all(&message).await.map_err(AcceptError::from_err)?;
        send.finish()?;
        // Keep the connection open until the caller has read the reply.
        connection.closed().await;
        Ok(())
    }
}
