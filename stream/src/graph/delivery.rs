use super::{EntitySignal, GraphInner, RefTarget};
use std::collections::VecDeque;

pub(crate) enum Cursor {
    Observe { next: usize },
    Drain,
}

#[derive(Default)]
pub(super) struct Deliveries {
    // One shared log for observers. Each unread delivery holds the entity
    // alive. A lagging observer keeps identities, never old field values.
    observers: usize,
    observed_from: usize,
    pending: VecDeque<(RefTarget, usize)>,
    // All drainers compete for the same queue, including any initial backlog.
    drainers: usize,
    draining: VecDeque<RefTarget>,
}

impl Deliveries {
    // Each queued delivery pins the resident. Reading transfers that pin
    // to the returned handle. Abandoning an unread delivery releases it.
    pub(super) fn enqueue(&mut self, target: RefTarget) -> usize {
        if self.observers > 0 {
            self.pending.push_back((target, self.observers));
        }
        if self.drainers > 0 {
            self.draining.push_back(target);
        }
        self.observers + usize::from(self.drainers > 0)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize { self.pending.len() + self.draining.len() }

    fn observed(&mut self, next: &mut usize) -> Option<RefTarget> {
        let (target, unread) = self.pending.get_mut(*next - self.observed_from)?;
        let target = *target;
        *next += 1;
        *unread -= 1;
        // All observers read in order, so the last one always retires the front.
        if *unread == 0 {
            debug_assert_eq!(*next, self.observed_from + 1);
            self.pending.pop_front();
            self.observed_from += 1;
        }
        Some(target)
    }
}

impl GraphInner {
    pub(crate) fn observe(&mut self) -> Cursor {
        let q = &mut self.deliveries;
        q.observers += 1;
        Cursor::Observe { next: q.observed_from + q.pending.len() }
    }

    pub(crate) fn drain(&mut self) -> Cursor {
        let q = &mut self.deliveries;
        if q.drainers == 0 {
            let mut backlog: Vec<_> = self.entities.values_mut().filter(|item| !item.taken).collect();
            backlog.sort_unstable_by_key(|item| item.sequence);
            for item in backlog {
                item.pins += 1;
                q.draining.push_back(item.entity.identity.target);
            }
        }
        q.drainers += 1;
        Cursor::Drain
    }

    pub(crate) fn next_delivery(&mut self, cursor: &mut Cursor) -> Option<RefTarget> {
        match cursor {
            Cursor::Observe { next } => self.deliveries.observed(next),
            Cursor::Drain => {
                let target = self.deliveries.draining.pop_front()?;
                self.take(target);
                Some(target)
            }
        }
    }

    pub(crate) fn unsubscribe(&mut self, cursor: &mut Cursor) -> Vec<EntitySignal> {
        let mut retired = Vec::new();
        match cursor {
            Cursor::Observe { next } => {
                self.deliveries.observers -= 1;
                while let Some(target) = self.deliveries.observed(next) {
                    retired.extend(self.release(target));
                }
            }
            Cursor::Drain => {
                self.deliveries.drainers -= 1;
                if self.deliveries.drainers == 0 {
                    while let Some(target) = self.deliveries.draining.pop_front() {
                        retired.extend(self.release(target));
                    }
                }
            }
        }
        retired
    }
}
