pub mod changes;
pub use ankurah_core_types::collation;
pub mod connector;
pub mod context;
pub mod entity;
#[cfg(feature = "stream")]
pub mod stream;
#[cfg(not(feature = "stream"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __impl_core_view_insert {
    ($view:ident, $component:ident) => {};
}
pub mod error;
#[cfg(not(feature = "bench-internals"))]
pub(crate) mod event_dag;
// The benchmark harness (workstream E) compiles in a separate unit and needs
// to reach the DAG engine. Under `bench-internals` the module is raised to
// `pub` so `bench_support` can wrap it; the default build keeps it crate-local.
#[cfg(feature = "bench-internals")]
pub mod event_dag;

/// Narrow, feature-gated entry points into the event DAG engine for the
/// benchmark harness. Never part of the default public surface.
#[cfg(feature = "bench-internals")]
pub mod bench_support;
pub mod component;
pub mod indexing;
pub(crate) mod internal;
pub mod livequery;
pub mod node;
pub mod peer_subscription;
pub mod policy;
pub mod property;
pub mod query_value;
pub mod reactor;
pub mod resultset;
pub mod retrieval;
pub mod selection;
pub mod session;
pub mod storage;
pub mod sync;
pub mod system;
pub mod task;
#[cfg(any(test, feature = "test-helpers"))]
pub mod test_helpers;
#[cfg(test)]
mod test_utils;
pub mod transaction;
pub mod util;
pub mod value;

pub mod schema;

#[cfg(feature = "uniffi")]
uniffi::setup_scaffolding!();
pub use component::Component;
pub use node::{Node, NodeState};
pub use property::Json;
pub use query_value::QueryValue;
pub use schema::resolver::{ModelResolutionError, ModelResolver, ResolvedProperty};

pub use ankurah_proto as proto;
pub use ankurah_proto::{ComponentId, EntityId};

// Catalog components use `core_path = "crate"` to reach these dependencies through Core.
#[doc(hidden)]
pub use ankql;
#[doc(hidden)]
pub use ankurah_signals as signals;

/// Portable declarations, property values and reference targets.
pub use ankurah_core_types as types;
pub use ankurah_core_types::BaseComponent;
