//! Time offline writers catching up over real local-process connections.
//! The application keeps an outbox. Reconnecting alone does not upload past commits.
#[path = "offline_reconnect/traffic.rs"]
mod traffic;

use ankurah::{core::storage::StorageEngine, policy::DEFAULT_CONTEXT, proto, signals::Peek, Context, Mutable, Node, PermissiveAgent};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;
use criterion::{criterion_group, criterion_main, Criterion};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

type Replica = Node<SledStorageEngine, PermissiveAgent>;

#[derive(Debug, Clone, Serialize, Deserialize, ankurah::Component)]
pub struct Note {
    #[active_type(LWW)]
    pub desktop: String,
    #[active_type(LWW)]
    pub laptop: String,
    #[active_type(LWW)]
    pub phone: String,
}

#[derive(Clone, Copy)]
struct Workload {
    shared: usize,
    cycles: usize,
    desktop: usize,
    laptop: usize,
    phone: usize,
    overlap: bool,
}

struct Writer {
    node: Replica,
    ctx: Context,
    note: NoteView,
    pending: Vec<proto::Event>,
}

impl Writer {
    async fn seed(server: &Replica, id: proto::EntityId) -> Self {
        let node = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
        let _link = LocalProcessConnection::new(&node, server).await.unwrap();
        let ctx = node.context_async(DEFAULT_CONTEXT).await.unwrap();
        let notes = ctx.fetch::<Note>("true").await.unwrap();
        assert_eq!(notes.len(), 2);
        let note = notes.into_iter().find(|n| n.id() == id).unwrap();
        Self { node, ctx, note, pending: Vec::new() }
    }

    async fn edit(&mut self, cycle: usize, count: usize, phone: bool) {
        for i in 1..=count {
            let tx = self.ctx.begin();
            let edit = self.note.edit(&tx).unwrap();
            let value = format!("{cycle}/{i}");
            if phone {
                edit.phone().unwrap().set(&value).unwrap();
            } else {
                edit.laptop().unwrap().set(&value).unwrap();
            }
            self.pending.extend(tx.commit_and_return_events().await.unwrap());
        }
        assert_eq!(self.pending.len(), count);
    }

    async fn upload(&mut self, server: &Replica) {
        for event in self.pending.drain(..) {
            let id = proto::TransactionId::new();
            let request = proto::NodeRequestBody::CommitTransaction { id: id.clone(), events: vec![event.into()] };
            let reply = self.node.request(server.id, &DEFAULT_CONTEXT, request).await.unwrap();
            assert!(matches!(reply, proto::NodeResponseBody::CommitComplete { id: ref done } if *done == id), "{reply:?}");
        }
    }
}

async fn scenario<L>(w: Workload, connect: impl AsyncFn(&Replica, &Replica) -> L) -> Duration {
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    let ctx = server.context_async(DEFAULT_CONTEXT).await.unwrap();
    let tx = ctx.begin();
    let initial = Note { desktop: String::new(), laptop: String::new(), phone: String::new() };
    let first = tx.create(&initial).await.unwrap().read().unwrap();
    let second = tx.create(&initial).await.unwrap().read().unwrap();
    tx.commit().await.unwrap();
    for i in 0..w.shared {
        let tx = ctx.begin();
        first.edit(&tx).unwrap().desktop().unwrap().set(&format!("shared/{i}")).unwrap();
        tx.commit().await.unwrap();
    }
    let edited = if w.overlap { first.id() } else { second.id() };
    let mut laptop = Writer::seed(&server, edited).await;
    let mut phone = if w.phone > 0 { Some(Writer::seed(&server, edited).await) } else { None };
    let mut elapsed = Duration::ZERO;
    for cycle in 1..=w.cycles {
        for i in 1..=w.desktop {
            let tx = ctx.begin();
            first.edit(&tx).unwrap().desktop().unwrap().set(&format!("{cycle}/{i}")).unwrap();
            tx.commit().await.unwrap();
        }
        laptop.edit(cycle, w.laptop, false).await;
        if let Some(phone) = &mut phone {
            phone.edit(cycle, w.phone, true).await;
        }
        let start = Instant::now();
        let _laptop_link = connect(&laptop.node, &server).await;
        laptop.upload(&server).await;
        let _phone_link = if let Some(phone) = &mut phone {
            let link = connect(&phone.node, &server).await;
            phone.upload(&server).await;
            Some(link)
        } else {
            None
        };
        let mut results = vec![laptop.ctx.fetch::<Note>("true").await.unwrap()];
        if let Some(phone) = &phone {
            results.push(phone.ctx.fetch::<Note>("true").await.unwrap());
        }
        elapsed += start.elapsed();

        // Different writers own different fields, so a lost concurrent edit
        // cannot pass the guard by winning an LWW tie.
        for notes in results {
            assert_eq!(notes.len(), 2);
            for note in notes {
                let expected = server.storage.get_state(note.id()).await.unwrap();
                assert_eq!(note.history().peek(), expected.payload.state.head);
                if note.id() == first.id() {
                    assert_eq!(note.desktop().unwrap(), format!("{cycle}/{}", w.desktop));
                }
                if note.id() == edited {
                    assert_eq!(note.laptop().unwrap(), format!("{cycle}/{}", w.laptop));
                    if w.phone > 0 {
                        assert_eq!(note.phone().unwrap(), format!("{cycle}/{}", w.phone));
                    }
                }
            }
        }
    }
    elapsed
}

fn offline(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let weekend = Workload { shared: 0, cycles: 1, desktop: 100, laptop: 10, phone: 0, overlap: true };
    let workloads = [
        ("weekend_same_note", weekend),
        ("weekend_shared_prefix", Workload { shared: 100, ..weekend }),
        ("weekend_separate_notes", Workload { overlap: false, ..weekend }),
        ("intermittent", Workload { shared: 0, cycles: 5, desktop: 3, laptop: 1, phone: 0, overlap: true }),
        ("three_writers", Workload { shared: 0, cycles: 1, desktop: 10, laptop: 10, phone: 10, overlap: true }),
    ];
    if std::env::var_os("ANKURAH_OFFLINE_TRAFFIC").is_some() {
        for (name, w) in workloads {
            let traffic = traffic::Traffic::default();
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(60), scenario(w, async |a, b| traffic.connect(a, b).await))
                    .await
                    .expect("traffic probe stalled");
            });
            traffic.report(name);
        }
        return;
    }

    let mut group = c.benchmark_group("convergence");
    for (name, w) in workloads {
        group.bench_function(name, |b| {
            b.iter_custom(|iters| {
                runtime.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iters {
                        elapsed += tokio::time::timeout(
                            Duration::from_secs(60),
                            scenario(w, async |a, b| LocalProcessConnection::new(a, b).await.unwrap()),
                        )
                        .await
                        .expect("offline workload stalled");
                    }
                    elapsed
                })
            })
        });
    }
    group.finish();
}
criterion_group!(benches, offline);
criterion_main!(benches);
