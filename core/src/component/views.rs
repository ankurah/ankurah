use super::{Component, Model, View};
use crate::{
    entity::{Entity, EntityAndContext, EntityView},
    error::RetrievalError,
    schema::ComponentStructDescriptor,
    BaseComponent,
};

/// Selects the views returned by a context read. A component selects its generated view,
/// `Entity` selects `EntityView`, and a tuple preserves the order and nesting of its members.
/// `Option<C>` selects `Some(C::View)` for members of `C` and `None` for other entities.
/// It adds no membership test to a query.
pub trait Projection {
    /// The corresponding view or tuple of views.
    type Views: Views;
}

impl<C: Component> Projection for C {
    type Views = C::View;
}

impl<C: Component> Projection for Option<C> {
    type Views = Option<C::View>;
}

impl Projection for Entity {
    type Views = EntityView;
}

/// A component view, an entity view, or a tuple of views for the same entity, used for casts and typed queries.
/// Each entity must belong to every required component. A query may name any component's properties,
/// including those of an optional view. A named sort key needs a component every match has.
/// A tuple has up to twelve members, and a member may itself be a tuple.
/// The wasm and UniFFI bindings query one view at a time; tuples are for Rust callers.
///
/// A bare property name is asked of these components, then, if none declares it, of each component the selection
/// requires with a `MEMBEROF` joined by `AND` at its top, and refused when two of either declare it as different
/// properties. `Component::name` names one of them by display name or label, else any component by label. A
/// property given by id needs no component.
pub trait Views: private::PrivateViews + Sized {
    /// The components to bind, including optional ones, in order.
    fn components() -> Vec<&'static ComponentStructDescriptor> {
        requested_components::<Self>().into_iter().map(|component| component.schema).collect()
    }

    /// View `entity` through each component. Only a missing membership yields an absent optional view.
    fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError>;
}

/// A component requested in the result. Only required components add a membership test.
pub struct RequestedComponent {
    pub(crate) schema: &'static ComponentStructDescriptor,
    pub(crate) required: bool,
}

/// Collect the components requested by `R` into a vector in tuple order.
pub(crate) fn requested_components<R: Views>() -> Vec<RequestedComponent> {
    let mut components = Vec::new();
    R::append_components(&mut components);
    components
}

mod private {
    // Seals `super::Views` so `views_of` can rely on the memberships the query requires.
    pub trait PrivateViews {
        /// Append the components requested by these views in tuple order. An entity view adds nothing.
        fn append_components(components: &mut Vec<super::RequestedComponent>);
    }
}

impl<V: View<Model: Model>> private::PrivateViews for V {
    fn append_components(components: &mut Vec<RequestedComponent>) {
        if let Some(schema) = V::Model::component() {
            components.push(RequestedComponent { schema, required: true });
        }
    }
}

impl<V: View<Model: Model>> Views for V {
    fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError> { V::from_entity(entity) }
}

impl<V: View<Model: Component>> private::PrivateViews for Option<V> {
    fn append_components(components: &mut Vec<RequestedComponent>) {
        components.push(RequestedComponent { schema: V::Model::descriptor(), required: false });
    }
}

impl<V: View<Model: Component>> Views for Option<V> {
    fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError> {
        match V::from_entity(entity) {
            Err(RetrievalError::MissingComponent { .. }) => Ok(None),
            view => view.map(Some),
        }
    }
}

/// Map nonempty tuples through twelve members, preserving nesting and order.
macro_rules! views_for_tuples {
    ($first:ident $(, $rest:ident)*) => {
        impl<$first: Projection $(, $rest: Projection)*> Projection for ($first, $($rest,)*) {
            type Views = ($first::Views, $($rest::Views,)*);
        }

        impl<$first: Views $(, $rest: Views)*> private::PrivateViews for ($first, $($rest,)*) {
            fn append_components(components: &mut Vec<RequestedComponent>) {
                $first::append_components(components);
                $($rest::append_components(components);)*
            }
        }

        impl<$first: Views $(, $rest: Views)*> Views for ($first, $($rest,)*) {
            fn views_of(entity: EntityAndContext) -> Result<Self, RetrievalError> {
                Ok(($first::views_of(entity.clone())?, $($rest::views_of(entity.clone())?,)*))
            }
        }
        views_for_tuples!($($rest),*);
    };
    () => {};
}
views_for_tuples!(A, B, C, D, E, F, G, H, I, J, K, L);
