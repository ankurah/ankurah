//! Component descriptors and property values shared by Core and streams.

use crate::{ComponentId, EntityId, NodeEpoch, PerEpochOnceCell, Property, PropertyError, PropertyId, SystemComponent, Value};
use std::cmp::Ordering;

/// Read and write a component's properties and inspect its descriptor.
/// Every derived component implements this trait, even when neither kind of view is enabled.
pub trait BaseComponent: Sized {
    /// The descriptor shared by Core and streams, including IDs bound by each node.
    fn descriptor() -> &'static ComponentStructDescriptor;
    /// Contribute the component's flat properties to a destination.
    fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError>;
    /// Reconstruct the component from its declared properties.
    fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError>;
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

/// A component's field definitions and the component ID resolved for each node.
#[derive(Debug)]
pub struct ComponentStructDescriptor {
    /// Source-level catalog registration label.
    pub label: &'static str,
    /// Display name.
    pub name: &'static str,
    /// Fields in source declaration order; wire identity is each field's full property ID.
    pub properties: &'static [StructProperty],
    /// An existing built-in component, when this is a system declaration.
    pub system: Option<SystemComponent>,
    /// Component ID as specified by the `id` attribute or the mint file.
    pub explicit_id: Option<EntityId>,
    /// Bundled serialized definition events. Only Core installs them into a node.
    pub minted: Option<&'static [u8]>,
    /// Per-build declaration correlation, never a portable identity.
    pub build_id: [u8; 16],
    /// Whether a reader must understand this component before acting on its representation.
    pub must_understand: bool,
    /// A fixed component ID or a catalog binding per node epoch.
    /// Pin built-in and explicit IDs here. For per-epoch bindings, set all property IDs first.
    pub resolved: PerEpochOnceCell<ComponentId>,
}

impl std::fmt::Display for ComponentStructDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.name) }
}

// Each declaration has one static descriptor. Its address stays fixed as nodes bind IDs.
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
    /// Whether the catalog still needs to supply a component or property ID for this epoch.
    pub fn needs_resolution(&self, epoch: NodeEpoch) -> bool {
        match self.resolved {
            // Registration binds every property before publishing the component ID.
            PerEpochOnceCell::PerEpoch(_) => self.resolved.get(epoch).is_err(),
            PerEpochOnceCell::Pinned(_) => self.properties.iter().any(|field| field.resolved.get(epoch).is_err()),
        }
    }

    /// The active field whose display name is `name`, if any.
    pub fn field_by_name(&self, name: &str) -> Option<&'static StructProperty> { self.properties.iter().find(|f| f.name == name) }
}

/// A field's definition and the property ID resolved for each node.
#[derive(Debug)]
pub struct StructProperty {
    /// The declaring component's catalog label.
    pub component_label: &'static str,
    /// Rust source field name.
    pub field: &'static str,
    /// Catalog and display name.
    pub name: &'static str,
    /// Previous catalog name used during registration.
    pub renamed_from: Option<&'static str>,
    /// Storage backend name used for catalog registration.
    pub backend: &'static str,
    /// Canonical persistent value type name.
    pub value_type: &'static str,
    /// Whether the component may omit the property.
    pub optional: bool,
    /// Property ID as specified by the `id` attribute or the mint file.
    pub explicit_id: Option<EntityId>,
    /// Per-build correlation, never a portable property identity.
    pub build_id: [u8; 16],
    /// A fixed property ID or a catalog binding per node epoch.
    /// Pin built-in and explicit IDs here, including IDs from a mint file.
    pub resolved: PerEpochOnceCell<PropertyId>,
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
}
