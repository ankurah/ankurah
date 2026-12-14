#![doc = include_str!("../README.md")]
mod bindings;
mod component;
mod entity;
mod error;
mod facts;
mod graph;
mod insert;
mod observe;
mod reader;
mod signature;
mod value;
mod view;
mod wire;
mod writer;

pub use ankurah_core_types as types;
pub use ankurah_core_types::{BaseComponent, EntityId, Property, Ref, StreamId, Value, ViewRef};
#[cfg(feature = "signals")]
#[doc(hidden)]
pub use ankurah_signals as signals;
pub use bindings::Bindings;
pub use component::{ComponentData, ComponentTuple, IntoComponentTuple};
pub use ed25519_dalek::{SigningKey, VerifyingKey};
pub use entity::{EntityAccess, EntityIdentity, StreamEntity};
pub use error::{Error, FinishError};
pub use graph::{EntityView, Graph};
pub use insert::{Insert, IntoEntity};
pub use reader::{Entities, Event, Events, Reader};
pub use signature::{Boundary, VerifiedSignature};
pub use view::{ReadAccess, ReadEntity, StreamComponent};
pub use wire::Limits;
pub use writer::{Reservation, SigningSchedule, WriteAccess, Writer};
