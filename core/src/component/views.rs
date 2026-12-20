use super::{Component, Model, View};
use crate::{
    entity::{Entity, EntityAndContext, EntityView},
    error::RetrievalError,
    schema::ComponentStructDescriptor,
};

/// Selects the views returned by a context read. A component selects its generated view,
/// `Entity` selects `EntityView`, and a tuple preserves the order and nesting of its members.
pub trait Projection {
    /// The corresponding view or tuple of views.
    type Views: Views;
}

impl<C: Component> Projection for C {
    type Views = C::View;
}

impl Projection for Entity {
    type Views = EntityView;
}

/// A component view, an entity view, or a tuple of views for the same entity, used for casts and typed queries.
/// Each entity must belong to every component. A query may name any of their properties.
/// A tuple has up to twelve members, and a member may itself be a tuple.
/// The wasm and UniFFI bindings query one view at a time; tuples are for Rust callers.
///
/// A bare property name is asked of these components, then, if none declares it, of each component the selection
/// requires with a `MEMBEROF` joined by `AND` at its top, and refused when two of either declare it as different
/// properties. `Component::name` names one of them by display name or label, else any component by label. A
/// property given by id needs no component.
pub trait Views: sealed::Sealed + Sized {
    /// The components every match belongs to, in order.
    fn components() -> Vec<&'static ComponentStructDescriptor>;

    /// View `entity`, a member of every one of `components()`, through each of them.
    fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError>;
}

// Seals `Views` to component views, entity views and tuples built from them. Core relies on
// `views_of` succeeding for every entity a query matched.
mod sealed {
    pub trait Sealed {}
}

impl<V: View<Model: Model>> sealed::Sealed for V {}

impl<V: View<Model: Model>> Views for V {
    fn components() -> Vec<&'static ComponentStructDescriptor> { V::Model::component().into_iter().collect() }

    fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError> { V::from_entity(entity) }
}

/// Map nonempty tuples through twelve members, preserving nesting and order.
macro_rules! views_for_tuples {
    ($first:ident $(, $rest:ident)*) => {
        impl<$first: Projection $(, $rest: Projection)*> Projection for ($first, $($rest,)*) {
            type Views = ($first::Views, $($rest::Views,)*);
        }

        impl<$first: Views $(, $rest: Views)*> sealed::Sealed for ($first, $($rest,)*) {}

        impl<$first: Views $(, $rest: Views)*> Views for ($first, $($rest,)*) {
            fn components() -> Vec<&'static ComponentStructDescriptor> { [$first::components() $(, $rest::components())*].concat() }

            fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError> {
                Ok(($first::views_of(entity.clone())?, $($rest::views_of(entity.clone())?,)*))
            }
        }
        views_for_tuples!($($rest),*);
    };
    () => {};
}
views_for_tuples!(A, B, C, D, E, F, G, H, I, J, K, L);
