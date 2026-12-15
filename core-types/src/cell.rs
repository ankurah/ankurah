use append_only_vec::AppendOnlyVec;
use std::sync::atomic::{AtomicU32, Ordering};

/// Identifies a node's node-scoped entities and descriptor bindings. Each node gets a fresh epoch;
/// a reset permanently halts that node. Connections and disconnections retain the same epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeEpoch(u32);

static NEXT_NODE_EPOCH: AtomicU32 = AtomicU32::new(1);

impl NodeEpoch {
    /// Reserved for temporary entities and pinned schema lookups before descriptor binding.
    pub const BOOTSTRAP: NodeEpoch = NodeEpoch(0);

    /// Allocate a unique epoch for a new node's catalog bindings.
    pub fn allocate() -> Self {
        let raw = NEXT_NODE_EPOCH.fetch_add(1, Ordering::Relaxed);
        assert!(raw != 0, "node epoch allocator exhausted (u32 wrapped)");
        Self(raw)
    }
}

/// A cell that is either pinned to a static value, or writable once per node epoch.
#[derive(Debug)]
pub enum PerEpochOnceCell<T: Copy> {
    /// A built-in, explicit, or minted identity shared across all epochs.
    Pinned(T),
    /// The first binding recorded for each epoch.
    PerEpoch(AppendOnlyVec<(u32, T)>),
}

/// The cell has no value for the requested node epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("cell is not initialized for {epoch:?}")]
pub struct UninitializedCell {
    /// The epoch that has no binding yet.
    pub epoch: NodeEpoch,
}

impl<T: Copy> PerEpochOnceCell<T> {
    /// Create an empty cell that resolves independently in each epoch.
    pub const fn per_epoch() -> Self { Self::PerEpoch(AppendOnlyVec::new()) }

    /// Return the value for `epoch`, or [`UninitializedCell`] if unset.
    /// Pinned values ignore the epoch.
    pub fn get(&self, epoch: NodeEpoch) -> Result<T, UninitializedCell> {
        match self {
            Self::Pinned(value) => Ok(*value),
            Self::PerEpoch(entries) => {
                entries.iter().find(|(e, _)| *e == epoch.0).map(|(_, value)| *value).ok_or(UninitializedCell { epoch })
            }
        }
    }

    /// Record a resolution without replacing an epoch's first value.
    pub fn set(&self, epoch: NodeEpoch, value: T) {
        match self {
            Self::Pinned(_) => {}
            Self::PerEpoch(entries) => {
                entries.push((epoch.0, value));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn epoch(n: u32) -> NodeEpoch { NodeEpoch(n) }

    #[test]
    fn first_entry_for_an_epoch_wins_for_its_lifetime() {
        let cell: PerEpochOnceCell<u8> = PerEpochOnceCell::per_epoch();
        cell.set(epoch(1), 10);
        cell.set(epoch(1), 20); // a later differing append cannot retype the epoch
        assert_eq!(cell.get(epoch(1)), Ok(10));
    }

    #[test]
    fn epochs_are_isolated() {
        let cell: PerEpochOnceCell<u8> = PerEpochOnceCell::per_epoch();
        cell.set(epoch(1), 10);
        cell.set(epoch(2), 20);
        assert_eq!(cell.get(epoch(1)), Ok(10));
        assert_eq!(cell.get(epoch(2)), Ok(20));
        assert_eq!(
            cell.get(epoch(3)),
            Err(UninitializedCell { epoch: epoch(3) }),
            "an unentered epoch misses; it never borrows another epoch's identity"
        );
    }

    #[test]
    fn pinned_is_valid_at_every_epoch_and_ignores_writes() {
        let cell = PerEpochOnceCell::Pinned(7u8);
        assert_eq!(cell.get(epoch(0)), Ok(7));
        assert_eq!(cell.get(epoch(99)), Ok(7));
        cell.set(epoch(0), 8);
        assert_eq!(cell.get(epoch(0)), Ok(7));
    }

    #[test]
    fn allocator_issues_distinct_values() {
        let a = NodeEpoch::allocate();
        let b = NodeEpoch::allocate();
        assert_ne!(a, b);
    }
}
