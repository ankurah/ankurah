//! Comparison-only experiment on complete fixtures with trusted generations.
//! Keep the exact common frontier. No replay chains or admission checks.
use super::{compare, AbstractCausalRelation, Clock, EventId, GetEvents, MemRetriever};
use ankurah_core::{node::HistoryConfig, storage::SkipLink};
use std::collections::HashMap;

type Tip = (u32, EventId);
pub(super) type Index = HashMap<EventId, Vec<SkipLink>>;

/// A plain ancestor link can hide a merge. Model a stricter indexing rule
/// that never jumps over a merge. Landing on the merge itself is fine.
pub(super) fn index(source: &MemRetriever) -> Index {
    let mut index = Index::new();
    let config = HistoryConfig::default();
    for (id, event) in &source.events {
        let generation = event.generation();
        for interval in &config.skip_intervals {
            let stride = interval.get();
            if generation <= stride || generation % stride != 0 {
                continue;
            }
            let mut cursor = id;
            for _ in 0..stride {
                let [(_, parent)] = source.events[cursor].parent.entries() else { break };
                cursor = parent;
            }
            let target = source.events[cursor].generation();
            if target == generation - stride {
                index.entry(id.clone()).or_default().push(SkipLink { event_id: cursor.clone(), generation: target });
            }
        }
    }
    index
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Equal,
    Descends,
    Ascends,
    Diverged(Vec<EventId>),
    Disjoint(EventId, EventId),
}

/// The reference also supplies the general DAG fallback when a walk hits a merge.
pub(super) async fn reference(source: &(impl GetEvents + Send + Sync), a: &Clock, b: &Clock, budget: usize) -> Verdict {
    use AbstractCausalRelation::*;
    let result = compare(source, a, b, budget).await.unwrap();
    match result.relation() {
        Equal => Verdict::Equal,
        StrictDescends { .. } => Verdict::Descends,
        StrictAscends => Verdict::Ascends,
        DivergedSince { meet, .. } => Verdict::Diverged(meet.clone()),
        Disjoint { subject_root, other_root, .. } => Verdict::Disjoint(subject_root.clone(), other_root.clone()),
        BudgetExceeded { .. } => panic!("fixture exceeds comparison budget"),
    }
}

fn links<'a>(index: Option<&'a Index>, tip: &Tip) -> &'a [SkipLink] { index.and_then(|map| map.get(&tip.1)).map_or(&[], Vec::as_slice) }

/// Trim the taller single-parent path without passing the shorter head.
async fn align(source: &impl GetEvents, tip: &mut Tip, floor: u32, index: Option<&Index>) -> bool {
    while tip.0 > floor {
        let event = source.get_event(&tip.1).await.unwrap();
        let [parent] = event.parent.entries() else { return false };
        *tip = match links(index, tip).iter().filter(|link| link.generation >= floor).min_by_key(|link| link.generation) {
            Some(link) => (link.generation, link.event_id.clone()),
            None => parent.clone(),
        };
    }
    true
}

pub(super) async fn walk(
    source: &(impl GetEvents + Send + Sync),
    subject: &Clock,
    comparison: &Clock,
    budget: usize,
    left: Option<&Index>,
    right: Option<&Index>,
) -> Verdict {
    let ([a], [b]) = (subject.entries(), comparison.entries()) else {
        return reference(source, subject, comparison, budget).await;
    };
    if a.0 == u32::MAX || b.0 == u32::MAX {
        return reference(source, subject, comparison, budget).await;
    }
    let (mut a, mut b) = (a.clone(), b.clone());
    let direction = a.0.cmp(&b.0);
    if align(source, &mut a, b.0, left).await && align(source, &mut b, a.0, right).await {
        if a == b {
            return match direction {
                std::cmp::Ordering::Equal => Verdict::Equal,
                std::cmp::Ordering::Greater => Verdict::Descends,
                std::cmp::Ordering::Less => Verdict::Ascends,
            };
        }
        let start = a.0;
        loop {
            let ea = source.get_event(&a.1).await.unwrap();
            let eb = source.get_event(&b.1).await.unwrap();
            if ea.parent.is_empty() && eb.parent.is_empty() {
                return Verdict::Disjoint(a.1, b.1);
            }
            let ([pa], [pb]) = (ea.parent.entries(), eb.parent.entries()) else { break };
            if pa == pb {
                return Verdict::Diverged(vec![pa.1.clone()]);
            }
            if left.is_none() && right.is_some() {
                // Probe the unindexed incoming branch to the nearest local
                // anchor. Wait one stride before speculating on a deep fork.
                // If we crossed the fork, refine with direct parents instead.
                let nearest = links(right, &b).iter().max_by_key(|link| link.generation);
                if let Some(y) = nearest.filter(|y| start - b.0 >= b.0 - y.generation) {
                    let mut probe = pa.clone();
                    if align(source, &mut probe, y.generation, None).await && probe.1 != y.event_id {
                        a = probe;
                        b = (y.generation, y.event_id.clone());
                        continue;
                    }
                }
            }
            // Equal destinations might be older than the nearest common
            // ancestor. Only jump to a pair that is still distinct.
            let pair = links(left, &a)
                .iter()
                .filter_map(|x| {
                    let y = links(right, &b).iter().find(|y| y.generation == x.generation && y.event_id != x.event_id)?;
                    Some((x, y))
                })
                .min_by_key(|(x, _)| x.generation);
            if let Some((x, y)) = pair {
                a = (x.generation, x.event_id.clone());
                b = (y.generation, y.event_id.clone());
            } else {
                a = pa.clone();
                b = pb.clone();
            }
        }
    }

    // Only unbranched tails have been trimmed. At a merge, compare the
    // remaining heads with all their parents, including any foreign line.
    let a = Clock::new(vec![a]).unwrap();
    let b = Clock::new(vec![b]).unwrap();
    reference(source, &a, &b, budget).await
}
