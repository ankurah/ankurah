//! Property and component references used through the query pipeline.

use crate::ast::{ComponentId, PathExpr, PropertyPath};
use ankurah_core_types::{BaseComponent, ComponentStructDescriptor, PerEpochOnceCell};

/// Fixes property and component reference representations for an entire query tree.
pub trait Stage: Clone + std::fmt::Debug + PartialEq + 'static {
    /// How a property reference is written at this stage.
    type Path: ankurah_core_types::Path + Clone + std::fmt::Debug + std::fmt::Display + PartialEq;
    /// How a membership predicate refers to a component at this stage.
    type ComponentRef: Clone + std::fmt::Debug + std::fmt::Display + Ord;
}

/// A component reference before the node resolves names and declarations.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, strum::Display)]
pub enum ParsedComponentRef {
    #[strum(transparent)]
    Id(ComponentId),
    #[strum(transparent)]
    Label(String),
    /// Keep the declaration even when a mint fixes the ID. A required `MEMBEROF`
    /// can guide property name resolution elsewhere in the selection, and the
    /// node may still need to register the component's property definitions.
    #[strum(transparent)]
    Declaration(&'static ComponentStructDescriptor),
}

impl ParsedComponentRef {
    /// The ID known without a node, including minted, explicit, and built-in IDs.
    /// Reading it leaves the declaration available for registration and property lookup.
    pub fn as_id(&self) -> Option<&ComponentId> {
        match self {
            Self::Id(id) => Some(id),
            Self::Declaration(component) => match &component.resolved {
                PerEpochOnceCell::Pinned(id) => Some(id),
                PerEpochOnceCell::PerEpoch(_) => None,
            },
            Self::Label(_) => None,
        }
    }
}

impl From<ComponentId> for ParsedComponentRef {
    fn from(id: ComponentId) -> Self { Self::Id(id) }
}

impl From<String> for ParsedComponentRef {
    fn from(label: String) -> Self { Self::Label(label) }
}

impl From<&str> for ParsedComponentRef {
    fn from(label: &str) -> Self { Self::Label(label.into()) }
}

/// The value named `Playable` beside a derived `struct Playable { ... }`.
pub struct ComponentType<C: BaseComponent>(pub std::marker::PhantomData<fn() -> C>);

/// An argument to `MEMBEROF`: a component declaration or an already resolved ID.
pub trait MembershipArgument {
    fn component_ref(self) -> ParsedComponentRef;
}

impl<C: BaseComponent> MembershipArgument for ComponentType<C> {
    fn component_ref(self) -> ParsedComponentRef { ParsedComponentRef::Declaration(C::descriptor()) }
}

impl MembershipArgument for ComponentId {
    fn component_ref(self) -> ParsedComponentRef { ParsedComponentRef::Id(self) }
}

impl MembershipArgument for &ComponentId {
    fn component_ref(self) -> ParsedComponentRef { ParsedComponentRef::Id(*self) }
}

/// Unresolved component references and component-scoped property names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parsed;

impl Stage for Parsed {
    type Path = PathExpr;
    type ComponentRef = ParsedComponentRef;
}

/// Property and component references bound to durable identities; this stage crosses the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resolved;

impl Stage for Resolved {
    type Path = PropertyPath;
    type ComponentRef = ComponentId;
}
