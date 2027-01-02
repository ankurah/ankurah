//! Component descriptors and property values shared by Core and streams.

use crate::{ComponentId, EntityId, Property, PropertyError, PropertyId, SystemComponent, Value};
use std::cmp::Ordering;

/// Read and write a component's properties and inspect its descriptor.
/// Every derived component implements this trait, even when neither kind of view is enabled.
pub trait BaseComponent: Sized {
    /// The descriptor shared by Core and streams. Declare every property the
    /// component reads so an owning reader can retain fields needed later.
    fn descriptor() -> &'static ComponentStructDescriptor;
    /// Contribute the component's flat properties to a destination.
    fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError>;
    /// Reconstruct the component from its declared properties.
    fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError>;

    /// Consume a component, allowing its fields to move into the writer.
    fn into_properties(self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError> { self.write_properties(writer) }

    /// Read a component from a disposable source. Custom implementations that
    /// read a field more than once can keep using the ordinary reader.
    fn take_properties(reader: &mut dyn PropertyReader) -> Result<Self, PropertyError> { Self::read_properties(reader) }
}

/// One component or a tuple of components on the same entity.
///
/// A reader can decode a tuple in either case and return the shape the caller requested.
pub trait ComponentSet: Sized {
    /// The tuple of components to read together.
    type Tuple;
    /// Return the requested component or tuple of components.
    fn from_tuple(components: Self::Tuple) -> Self;
}

// Keep these implementations beside BaseComponent so Rust can rule out
// a tuple also being a single component.
impl<C: BaseComponent> ComponentSet for C {
    type Tuple = (C,);
    fn from_tuple(components: Self::Tuple) -> Self { components.0 }
}

macro_rules! component_sets {
    ($($name:ident),*) => {
        impl<$($name: BaseComponent),*> ComponentSet for ($($name,)*) {
            type Tuple = Self;
            fn from_tuple(components: Self) -> Self { components }
        }
        component_sets!(@tail $($name),*);
    };
    (@tail $first:ident $(, $rest:ident)*) => { component_sets!($($rest),*); };
    (@tail) => {};
}
component_sets!(A, B, C, D, E, F, G, H, I, J, K, L);

/// A component's identity and the definitions a node needs to install.
#[derive(Debug, Clone, Copy)]
pub enum ComponentDefinition {
    /// A built-in component known to every node.
    System(SystemComponent),
    /// A component defined by a mint file.
    Minted {
        /// The component entity created by the mint.
        id: EntityId,
        /// Serialized creation events for local installation.
        events: &'static [u8],
    },
}

/// A component's fixed identity and field definitions.
#[derive(Debug)]
pub struct ComponentStructDescriptor {
    /// Catalog label.
    pub label: &'static str,
    /// Display name.
    pub name: &'static str,
    /// Fields in source declaration order; wire identity is each field's full property ID.
    pub properties: &'static [StructProperty],
    /// The system definition or bundled mint for this component.
    pub definition: ComponentDefinition,
    /// Whether a reader must understand this component before acting on its representation.
    pub must_understand: bool,
}

impl std::fmt::Display for ComponentStructDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.name) }
}

// Each declaration has one static descriptor.
impl PartialEq for &'static ComponentStructDescriptor {
    fn eq(&self, other: &Self) -> bool { std::ptr::eq(*self, *other) }
}

impl Eq for &'static ComponentStructDescriptor {}

impl PartialOrd for &'static ComponentStructDescriptor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for &'static ComponentStructDescriptor {
    fn cmp(&self, other: &Self) -> Ordering { std::ptr::from_ref(*self).cmp(&std::ptr::from_ref(*other)) }
}

impl ComponentStructDescriptor {
    /// The component ID is known before installation on any node.
    pub const fn id(&self) -> ComponentId {
        match self.definition {
            ComponentDefinition::System(system) => ComponentId::System(system),
            ComponentDefinition::Minted { id, .. } => ComponentId::EntityId(id),
        }
    }

    /// The active field whose display name is `name`, if any.
    pub fn field_by_name(&self, name: &str) -> Option<&'static StructProperty> { self.properties.iter().find(|f| f.name == name) }
}

/// A field's definition and fixed property ID.
#[derive(Debug)]
pub struct StructProperty {
    /// The declaring component's catalog label.
    pub component_label: &'static str,
    /// Rust source field name.
    pub field: &'static str,
    /// Catalog and display name.
    pub name: &'static str,
    /// Storage backend for this property.
    pub backend: &'static str,
    /// Canonical persistent value type name.
    pub value_type: &'static str,
    /// Whether the component may omit the property.
    pub optional: bool,
    /// The property's system or minted identity.
    pub id: PropertyId,
}

impl StructProperty {
    /// Read this field as its Rust type, preserving references within the graph.
    pub fn read_from<T: Property>(&self, reader: &dyn PropertyReader) -> Result<T, PropertyError> { T::from_value(reader.read(self)?) }

    /// Write this field together with its declaration.
    pub fn write_to<T: Property>(&self, writer: &mut dyn PropertyWriter, value: &T) -> Result<(), PropertyError> {
        writer.write(self, value.into_value()?)
    }
}

/// A destination for one component's declared property values.
pub trait PropertyWriter {
    /// Accept a field value; absence represents an omitted optional property.
    fn write(&mut self, property: &StructProperty, value: Option<Value>) -> Result<(), PropertyError>;
}

/// A source for a component's declared property values.
pub trait PropertyReader {
    /// Find a field by its declaration, preserving graph-local reference targets.
    fn read(&self, property: &StructProperty) -> Result<Option<Value>, PropertyError>;
    /// Read a field for the last time in this component. The reader may transfer ownership.
    fn take(&mut self, property: &StructProperty) -> Result<Option<Value>, PropertyError> { self.read(property) }
}
