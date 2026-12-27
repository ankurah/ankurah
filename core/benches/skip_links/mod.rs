//! Opt-in experiment. Run with ANKURAH_SKIP_LINKS=1 and the skip_links filter.
use super::{
    compare, diamond_chain, disjoint, linear_deep, wide_antichain, AbstractCausalRelation, BenchmarkId, Clock, Criterion, Event, EventId,
    GetEvents, MemRetriever, RetrievalError, Scenario, DEFAULT_BUDGET,
};
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};
use walk::{Index, Verdict};

mod walk;

struct Counted<'a> {
    source: &'a MemRetriever,
    reads: AtomicUsize,
}

#[async_trait]
impl GetEvents for Counted<'_> {
    async fn get_event(&self, id: &EventId) -> Result<Event, RetrievalError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.source.get_event(id).await
    }

    async fn event_stored(&self, id: &EventId) -> Result<bool, RetrievalError> { self.source.event_stored(id).await }
}

#[derive(Clone, Copy)]
enum Mode {
    Full,
    Parents,
    Local,
    Both,
}

impl Mode {
    async fn compare(self, source: &(impl GetEvents + Send + Sync), scenario: &Scenario, index: &Index) -> Verdict {
        let Scenario { subject, comparison, events, .. } = scenario;
        // Keep budget exhaustion from masquerading as a fast comparison.
        let budget = DEFAULT_BUDGET.max(*events as usize);
        let (a, b) = match self {
            Self::Full => return walk::reference(source, subject, comparison, budget).await,
            Self::Parents => (None, None),
            Self::Local => (None, Some(index)),
            Self::Both => (Some(index), Some(index)),
        };
        walk::walk(source, subject, comparison, budget, a, b).await
    }
}

fn extend(source: &mut MemRetriever, mut tip: EventId, count: usize) -> EventId {
    for _ in 0..count {
        tip = source.event(source.events.len() as u32, &[tip]);
    }
    tip
}

/// Separate the distance to the fork from the amount of shared history.
/// A criss-cross merge leaves two maximal common ancestors.
fn fork(trunk: usize, incoming: usize, local: usize, criss_cross: bool) -> Scenario {
    let mut r = MemRetriever::new();
    let root = r.event(0, &[]);
    let base = extend(&mut r, root, trunk - 1);
    let (a, b) = if criss_cross {
        let x = r.event(trunk as u32, std::slice::from_ref(&base));
        let y = r.event(trunk as u32 + 1, &[base]);
        let parents = [x, y];
        (r.event(trunk as u32 + 2, &parents), r.event(trunk as u32 + 3, &parents))
    } else {
        (base.clone(), base)
    };
    let a = extend(&mut r, a, incoming);
    let b = extend(&mut r, b, local);
    Scenario { subject: r.clock(&[a]), comparison: r.clock(&[b]), events: r.events.len() as u64, retriever: r }
}

/// Each side repeatedly forks and rejoins after the shared root.
fn merge_heavy(diamonds: usize) -> Scenario {
    let mut r = MemRetriever::new();
    let root = r.event(0, &[]);
    let mut arm = || {
        let mut tip = root.clone();
        for _ in 0..diamonds {
            let a = r.event(r.events.len() as u32, std::slice::from_ref(&tip));
            let b = r.event(r.events.len() as u32, &[tip]);
            tip = r.event(r.events.len() as u32, &[a, b]);
        }
        tip
    };
    let a = arm();
    let b = arm();
    Scenario { subject: r.clock(&[a]), comparison: r.clock(&[b]), events: r.events.len() as u64, retriever: r }
}

/// Vary the position of the fork relative to the index. In particular, a
/// shared jump target can be behind the fork, and a merge can sit inside a stride.
async fn check_boundaries() {
    let mut checked = 0;
    for trunk in [9, 10, 11, 99, 100, 101] {
        for incoming in [0, 1, 9, 10, 11, 31, 100] {
            for local in [0, 1, 9, 10, 11, 31, 100] {
                for crossed in [false, true] {
                    let s = fork(trunk, incoming, local, crossed);
                    let index = walk::index(&s.retriever);
                    let expected = Mode::Full.compare(&s.retriever, &s, &index).await;
                    for mode in [Mode::Parents, Mode::Local, Mode::Both] {
                        let actual = mode.compare(&s.retriever, &s, &index).await;
                        assert_eq!(actual, expected, "trunk={trunk}, incoming={incoming}, local={local}, crossed={crossed}");
                    }
                    checked += 1;
                }
            }
        }
    }
    eprintln!("Checked {checked} fork and merge cases against compare()");
}

pub(super) fn bench(c: &mut Criterion) {
    if std::env::var("ANKURAH_SKIP_LINKS").as_deref() != Ok("1") {
        return;
    }
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(check_boundaries());
    let mut run = |name: &str, s: Scenario| {
        let index = walk::index(&s.retriever);
        let counted = Counted { source: &s.retriever, reads: AtomicUsize::new(0) };
        let expected = rt.block_on(Mode::Full.compare(&s.retriever, &s, &index));
        let mut group = c.benchmark_group(format!("skip_links/{name}"));
        for (label, mode) in [("full", Mode::Full), ("parents", Mode::Parents), ("local", Mode::Local), ("both", Mode::Both)] {
            counted.reads.store(0, Ordering::Relaxed);
            let result = rt.block_on(mode.compare(&counted, &s, &index));
            assert_eq!(result, expected, "{name}/{label}");
            eprintln!("reads {name} {label} {}", counted.reads.load(Ordering::Relaxed));
            group.bench_function(BenchmarkId::from_parameter(label), |b| {
                b.to_async(&rt).iter(|| mode.compare(&s.retriever, &s, &index));
            });
        }
        group.finish();
    };

    for n in [10, 100, 1000] {
        run(&format!("linear_{n}"), linear_deep(n));
    }
    for n in [4, 16, 64] {
        run(&format!("diamond_{n}"), diamond_chain(n));
        run(&format!("wide_{n}"), wide_antichain(n));
    }
    for n in [10, 100] {
        run(&format!("disjoint_{n}"), disjoint(n));
    }
    // Vary how far each side advanced since the fork, independently of depth.
    run("deep_siblings", fork(999, 1, 1, false));
    run("short_fork", fork(997, 3, 3, false));
    run("balanced_100", fork(137, 100, 100, false));
    run("balanced_1000", fork(137, 1000, 1000, false));
    run("incoming_long", fork(137, 1000, 23, false));
    run("local_long", fork(137, 23, 1000, false));
    run("criss_cross", fork(137, 500, 500, true));
    run("merge_heavy_64", merge_heavy(64));
    run("linear_gap_9900", fork(100, 9900, 0, false));
}
