use std::sync::atomic::{AtomicU32, Ordering};

/// Identifies a node's entities. Each node gets a fresh epoch;
/// a reset permanently halts that node. Connections and disconnections retain the same epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeEpoch(u32);

static NEXT_NODE_EPOCH: AtomicU32 = AtomicU32::new(1);

impl NodeEpoch {
    /// Reserved for temporary entities.
    pub const BOOTSTRAP: NodeEpoch = NodeEpoch(0);

    /// Allocate a unique epoch for a new node.
    pub fn allocate() -> Self {
        let raw = NEXT_NODE_EPOCH.fetch_add(1, Ordering::Relaxed);
        assert!(raw != 0, "node epoch allocator exhausted (u32 wrapped)");
        Self(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocator_issues_distinct_values() {
        let a = NodeEpoch::allocate();
        let b = NodeEpoch::allocate();
        assert_ne!(a, b);
    }
}
