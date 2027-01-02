//! Durable reads and live updates through the public Context API. Run with
//! cargo bench --locked -p ankurah-tests --bench peer_exchange
//! Each iteration starts with connected peers and a resolved catalog.
//! Setup, warm-up reads and checks are excluded.

use ankurah::{changes::ChangeSet, core::node::nocache, policy::DEFAULT_CONTEXT, signals::Subscribe, Context, Node, PermissiveAgent};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;
use ankurah_websocket_client::WebsocketClient;
use ankurah_websocket_server::WebsocketServer;
use criterion::{criterion_group, criterion_main, Criterion, SamplingMode};
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpListener, TcpStream,
    },
    sync::mpsc,
    time::{sleep_until, timeout},
};

#[derive(Debug, Clone, Serialize, Deserialize, ankurah::Component)]
pub struct Doc {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub body: String,
}

#[derive(Clone, Copy)]
enum Link {
    Local,
    Websocket,
    Delayed,
}

impl Link {
    fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Websocket => "websocket",
            Self::Delayed => "websocket_10ms_each_way",
        }
    }
}

// Delay by arrival time in each direction. Sleeping once per read would
// impose a bandwidth limit dependent on how TCP happens to split a write.
async fn forward(mut input: OwnedReadHalf, mut output: OwnedWriteHalf) -> io::Result<()> {
    let (send, mut receive) = mpsc::channel(128);
    let reader = async move {
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let len = input.read(&mut buffer).await?;
            if len == 0 {
                return Ok(());
            }
            let due = tokio::time::Instant::now() + Duration::from_millis(10);
            if send.send((due, buffer[..len].to_vec())).await.is_err() {
                return Ok(());
            }
        }
    };
    let writer = async move {
        while let Some((due, bytes)) = receive.recv().await {
            sleep_until(due).await;
            output.write_all(&bytes).await?;
        }
        output.shutdown().await
    };
    tokio::try_join!(reader, writer)?;
    Ok(())
}

async fn delay_link(listener: TcpListener, server: SocketAddr) -> io::Result<()> {
    let (client, _) = listener.accept().await?;
    let upstream = TcpStream::connect(server).await?;
    client.set_nodelay(true)?;
    upstream.set_nodelay(true)?;
    let (client_in, client_out) = client.into_split();
    let (server_in, server_out) = upstream.into_split();
    tokio::try_join!(forward(client_in, server_out), forward(server_in, client_out))?;
    Ok(())
}

#[derive(Clone, Copy)]
enum Operation {
    Cold,
    Unchanged,
    Subscribe,
    Push,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Unchanged => "unchanged",
            Self::Subscribe => "subscribe",
            Self::Push => "push",
        }
    }
}

#[derive(Clone, Copy)]
struct Case {
    link: Link,
    rows: usize,
    bytes: usize,
    operation: Operation,
}

impl Case {
    async fn fetch(self, ctx: &Context) -> anyhow::Result<Duration> {
        let start = Instant::now();
        let results = ctx.fetch::<Doc>("title != 'absent'").await?;
        let elapsed = start.elapsed();
        assert_eq!(results.len(), self.rows);
        for row in results {
            assert_eq!(row.body()?.len(), self.bytes);
        }
        Ok(elapsed)
    }

    async fn measure(self, local: &Context, remote: &Context) -> anyhow::Result<Duration> {
        match self.operation {
            Operation::Cold => self.fetch(remote).await,
            Operation::Unchanged => {
                // A plain selection requires a durable answer even with a full cache.
                self.fetch(remote).await?;
                self.fetch(remote).await
            }
            Operation::Subscribe => {
                let start = Instant::now();
                let query = remote.query_wait::<Doc>(nocache("title != 'absent'")?).await?;
                let elapsed = start.elapsed();
                assert_eq!(query.ids().len(), self.rows);
                Ok(elapsed)
            }
            Operation::Push => {
                let doc = local.fetch_one::<Doc>("title = '0'").await?.unwrap();
                let query = remote.query_wait::<Doc>(nocache("title = '0'")?).await?;
                assert_eq!(query.ids(), [doc.id()]);
                let (send, mut receive) = mpsc::unbounded_channel();
                let _guard = query.subscribe(move |changes: ChangeSet<DocView>| {
                    let _ = send.send((Instant::now(), changes));
                });
                // The first update can open a stream. Time the next steady-state edit.
                let mut edit = async |body: &str| -> anyhow::Result<Duration> {
                    let tx = local.begin();
                    doc.edit(&tx)?.body()?.set(&body.to_string())?;
                    let start = Instant::now();
                    tx.commit().await?;
                    let (arrival, changes) = receive.recv().await.unwrap();
                    let updates = changes.updated();
                    assert_eq!(updates.len(), 1);
                    assert_eq!(updates[0].body()?, body);
                    Ok(arrival - start)
                };
                edit("warm").await?;
                edit("measured").await
            }
        }
    }

    async fn run(self) -> anyhow::Result<Duration> {
        let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
        let local = server.context_async(DEFAULT_CONTEXT).await?;
        let txn = local.begin();
        for i in 0..self.rows {
            txn.create(&Doc { title: i.to_string(), body: "x".repeat(self.bytes) }).await?;
        }
        txn.commit().await?;

        let client = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
        let (connection, ws);
        let mut tasks = tokio::task::JoinSet::new();
        match self.link {
            Link::Local => {
                connection = Some(LocalProcessConnection::new(&client, &server).await?);
                ws = None;
            }
            Link::Websocket | Link::Delayed => {
                connection = None;
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let addr = listener.local_addr()?;
                let handler = WebsocketServer::new(server.clone()).route_handler();
                let app = axum::Router::new().route("/ws", axum::routing::get(handler));
                tasks.spawn(async move { axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await });
                let endpoint = if matches!(self.link, Link::Delayed) {
                    let proxy = TcpListener::bind("127.0.0.1:0").await?;
                    let endpoint = proxy.local_addr()?;
                    tasks.spawn(delay_link(proxy, addr));
                    endpoint
                } else {
                    addr
                };
                let socket = WebsocketClient::new(client.clone(), &format!("ws://{endpoint}")).await?;
                socket.wait_connected().await?;
                ws = Some(socket);
            }
        }
        let remote = client.context_async(DEFAULT_CONTEXT).await?;
        assert_eq!(remote.resolve_model_id::<Doc>().await?, local.resolve_model_id::<Doc>().await?);
        let elapsed = self.measure(&local, &remote).await?;
        if let Some(socket) = ws {
            socket.shutdown().await?;
        }
        drop(connection);
        tasks.shutdown().await;
        Ok(elapsed)
    }
}

fn peer_exchange(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    let mut group = c.benchmark_group("peer_exchange");
    group.sampling_mode(SamplingMode::Flat);
    for link in [Link::Local, Link::Websocket, Link::Delayed] {
        // The delayed lane needs only a few rows to expose a round trip per record.
        let shapes: &[(usize, usize)] = match link {
            Link::Local | Link::Websocket => &[(1, 128), (256, 128), (32, 160 * 1024), (1, 5 * 1024 * 1024)],
            Link::Delayed => &[(1, 128), (32, 128), (1, 1024 * 1024)],
        };
        let many = if matches!(link, Link::Delayed) { 32 } else { 256 };
        let cold = shapes.iter().map(|&(rows, bytes)| Case { link, rows, bytes, operation: Operation::Cold });
        let others = [
            Case { link, rows: many, bytes: 128, operation: Operation::Unchanged },
            Case { link, rows: many, bytes: 128, operation: Operation::Subscribe },
            Case { link, rows: 1, bytes: 128, operation: Operation::Push },
        ];
        for case in cold.chain(others) {
            let name = format!("{}/{}/{}x{}", link.name(), case.operation.name(), case.rows, case.bytes);
            group.bench_function(name, |b| {
                b.iter_custom(|iters| {
                    runtime.block_on(async {
                        let mut total = Duration::ZERO;
                        for _ in 0..iters {
                            total += timeout(Duration::from_secs(30), case.run()).await.expect("peer fetch timed out").unwrap();
                        }
                        total
                    })
                })
            });
        }
    }
    group.finish();
}

criterion_group!(benches, peer_exchange);
criterion_main!(benches);
