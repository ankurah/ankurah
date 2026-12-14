use crate::{Bindings, EntityView, Error};
use ankurah_core_types::{
    BaseComponent, ComponentSet, ComponentStructDescriptor, EntityId, Property, PropertyError, PropertyReader, PropertyWriter,
    StructProperty, Value, ValueType,
};
use std::collections::{BTreeMap, BTreeSet};

/// One membership and the property facts supplied alongside it. Unknown
/// components remain inspectable without executable adapters.
#[derive(Clone)]
pub struct ComponentData {
    pub id: EntityId,
    pub must_understand: bool,
    pub properties: BTreeMap<EntityId, Value>,
}

impl std::fmt::Debug for ComponentData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComponentData")
            .field("id", &self.id)
            .field("must_understand", &self.must_understand)
            .field("properties", &self.properties.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

// Keep one value per property on the entity. A component records which
// properties it supplied, so later writes through a sibling stay visible.
#[derive(Clone, Debug)]
pub struct Membership {
    pub must_understand: bool,
    pub fields: BTreeSet<EntityId>,
}
pub(crate) type Memberships = BTreeMap<EntityId, Membership>;

/// A tuple of components, from `()` through twelve members.
/// The same tuple type selects the components understood by a typed reader.
pub trait ComponentTuple: sealed::Sealed {}
impl<T: sealed::Sealed> ComponentTuple for T {}

/// A single component or a tuple of components to write to one entity.
pub trait IntoComponentTuple<T: ComponentTuple> {
    fn into_tuple(self) -> T;
}

impl<T: ComponentTuple> IntoComponentTuple<T> for T {
    fn into_tuple(self) -> T { self }
}

impl<C: BaseComponent> IntoComponentTuple<(C,)> for C {
    fn into_tuple(self) -> (C,) { (self,) }
}

pub(crate) mod sealed {
    use super::*;
    pub trait Sealed: ComponentSet<Tuple = Self> {
        fn collect(&self, bindings: &Bindings, out: &mut Vec<ComponentData>) -> Result<(), Error>;
        fn names(bindings: &Bindings, out: &mut Vec<EntityId>) -> Result<(), Error>;
        fn read(entity: &EntityView) -> Result<Self, Error>;
    }
}
impl sealed::Sealed for () {
    fn collect(&self, _: &Bindings, _: &mut Vec<ComponentData>) -> Result<(), Error> { Ok(()) }
    fn names(_: &Bindings, _: &mut Vec<EntityId>) -> Result<(), Error> { Ok(()) }
    fn read(_: &EntityView) -> Result<Self, Error> { Ok(()) }
}
macro_rules! tuples {
    ($($name:ident),+) => {
        impl<$($name: BaseComponent),+> sealed::Sealed for ($($name,)+) {
            #[allow(non_snake_case)]
            fn collect(&self, bindings: &Bindings, out: &mut Vec<ComponentData>) -> Result<(), Error> {
                let ($($name,)+) = self;
                $(out.push(collect(bindings, $name)?);)+
                Ok(())
            }
            fn names(bindings: &Bindings, out: &mut Vec<EntityId>) -> Result<(), Error> { $(out.push(bindings.component_id($name::descriptor())?);)+ Ok(()) }
            fn read(entity: &EntityView) -> Result<Self, Error> {
                Ok(($(read_component::<$name>(entity)?,)+))
            }
        }
    };
}
tuples!(A);
tuples!(A, B);
tuples!(A, B, C);
tuples!(A, B, C, D);
tuples!(A, B, C, D, E);
tuples!(A, B, C, D, E, F);
tuples!(A, B, C, D, E, F, G);
tuples!(A, B, C, D, E, F, G, H);
tuples!(A, B, C, D, E, F, G, H, I);
tuples!(A, B, C, D, E, F, G, H, I, J);
tuples!(A, B, C, D, E, F, G, H, I, J, K);
tuples!(A, B, C, D, E, F, G, H, I, J, K, L);

pub(crate) fn written<C: ComponentTuple>(bindings: &Bindings, components: &C) -> Result<Vec<ComponentData>, Error> {
    let mut out = Vec::new();
    components.collect(bindings, &mut out)?;
    out.sort_unstable_by_key(|c| c.id);
    if let Some(pair) = out.windows(2).find(|pair| pair[0].id == pair[1].id) {
        return Err(Error::DuplicateComponent(pair[0].id));
    }
    Ok(out)
}
fn collect<C: BaseComponent>(bindings: &Bindings, component: &C) -> Result<ComponentData, Error> {
    let descriptor = C::descriptor();
    let id = bindings.component_id(descriptor)?;
    let mut collector = Collector { bindings, descriptor, seen: BTreeSet::new(), properties: BTreeMap::new(), error: None };
    let result = component.write_properties(&mut collector);
    if let Some(error) = collector.error {
        return Err(error);
    }
    result?;
    for property in descriptor.properties {
        let id = bindings.property_id(property)?;
        if !property.optional && !collector.properties.contains_key(&id) {
            return Err(Error::Property(PropertyError::Missing));
        }
    }
    Ok(ComponentData { id, must_understand: descriptor.must_understand, properties: collector.properties })
}
struct Collector<'a> {
    bindings: &'a Bindings,
    descriptor: &'static ComponentStructDescriptor,
    seen: BTreeSet<EntityId>,
    properties: BTreeMap<EntityId, Value>,
    error: Option<Error>,
}
impl Collector<'_> {
    fn put(&mut self, property: &StructProperty, value: Option<Value>) -> Result<(), Error> {
        let declared = self
            .descriptor
            .properties
            .iter()
            .find(|p| p.field == property.field && p.explicit_id == property.explicit_id && p.value_type == property.value_type)
            .ok_or(Error::Invalid("component wrote an undeclared property"))?;
        let id = self.bindings.property_id(declared)?;
        if !self.seen.insert(id) {
            return Err(Error::DuplicateProperty(id));
        }
        if let Some(value) = value {
            check_type(property, &value)?;
            self.properties.insert(id, value);
        } else if !property.optional {
            return Err(Error::Property(PropertyError::Missing));
        }
        Ok(())
    }
}
impl PropertyWriter for Collector<'_> {
    fn write(&mut self, property: &StructProperty, value: Option<Value>) -> Result<(), PropertyError> {
        if self.error.is_some() {
            return Err(PropertyError::Missing);
        }
        if let Err(error) = self.put(property, value) {
            self.error = Some(error);
            return Err(PropertyError::Missing);
        }
        Ok(())
    }
}
fn check_type(property: &StructProperty, value: &Value) -> Result<(), PropertyError> {
    let actual = value.value_type();
    if ValueType::from_property_str(property.value_type) == Some(actual) {
        return Ok(());
    }
    Err(PropertyError::InvalidValue { value: format!("{actual:?}"), ty: property.value_type.to_owned() })
}
fn field_value(entity: &EntityView, property: &StructProperty, id: EntityId) -> Result<Option<Value>, PropertyError> {
    let value = entity.properties.get(&id);
    if let Some(value) = value {
        check_type(property, value)?;
    } else if !property.optional {
        return Err(PropertyError::Missing);
    }
    Ok(value.cloned())
}
struct Fields<'a>(&'a EntityView);
impl PropertyReader for Fields<'_> {
    fn read(&self, property: &StructProperty) -> Result<Option<Value>, PropertyError> {
        let id = self
            .0
            .bindings
            .property_id(property)
            .map_err(|_| PropertyError::InvalidValue { value: property.name.to_owned(), ty: "property entity ID".to_owned() })?;
        field_value(self.0, property, id)
    }
}
pub(crate) fn read_property<T: Property>(entity: &EntityView, property: &StructProperty) -> Result<T, Error> {
    let id = entity.bindings.property_id(property)?;
    Ok(T::from_value(field_value(entity, property, id)?)?)
}
fn read_component<C: BaseComponent>(entity: &EntityView) -> Result<C, Error> {
    let descriptor = C::descriptor();
    let id = entity.bindings.component_id(descriptor)?;
    if !entity.components.contains_key(&id) {
        return Err(Error::MissingComponent(id));
    }
    // Report the missing binding by name before entering the narrower PropertyReader API.
    for property in descriptor.properties {
        entity.bindings.property_id(property)?;
    }
    Ok(C::read_properties(&Fields(entity))?)
}
pub(crate) fn read<C: ComponentTuple>(entity: &EntityView) -> Result<C, Error> {
    require_understood::<C>(entity)?;
    C::read(entity)
}
/// Refuse a reader that would act on an entity without understanding all of its required components.
pub(crate) fn require_understood<C: ComponentTuple>(entity: &EntityView) -> Result<(), Error> {
    let mut understood = Vec::new();
    C::names(&entity.bindings, &mut understood)?;
    check_required(&entity.components, &understood)
}
pub(crate) fn check_required(components: &Memberships, understood: &[EntityId]) -> Result<(), Error> {
    let missing =
        components.iter().filter_map(|(id, c)| (c.must_understand && !understood.contains(id)).then_some(*id)).collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(Error::NotUnderstood(missing));
    }
    Ok(())
}
