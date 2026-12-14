//! Dependency-leaf durable identities and values shared by the query,
//! protocol, core, and storage crates.

#![deny(missing_docs)]

#[cfg(feature = "uniffi")]
uniffi::setup_scaffolding!();

mod cell;
pub mod collation;
mod component;
mod component_id;
mod entity_id;
mod error;
pub mod key_spec;
mod node_id;
pub mod ordering;
mod path;
mod property;
mod property_id;
mod property_path;
mod reference;
mod scan_direction;
mod stream_id;
mod value;
mod value_type;
mod view_ref;

pub use component_id::{ComponentId, SystemComponent};
pub use entity_id::EntityId;
pub use error::{DecodeError, IdParseError};
pub use node_id::NodeId;
pub use path::Path;
pub use property_id::{PropertyId, SystemProperty};
pub use property_path::PropertyPath;
pub use scan_direction::ScanDirection;
pub use stream_id::StreamId;
pub use value::{CastError, Value, ValueParseError};
pub use value_type::ValueType;

pub use cell::{NodeEpoch, PerEpochOnceCell, UninitializedCell};
pub use component::{BaseComponent, ComponentSet, ComponentStructDescriptor, PropertyReader, PropertyWriter, StructProperty};
pub use property::{Property, PropertyError};
pub use reference::{LocalRefScope, LocalReferenceError, Ref, RefResolver, RefTarget};
pub use view_ref::{SyncRefResolver, ViewRef};
