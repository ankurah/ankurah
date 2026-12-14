//! Exchange selected components of one entity between Core and a stream.

use crate::{
    component::{Component, Components, View},
    context::Context,
    entity::Entity,
    error::{MutationError, RetrievalError},
    property::PropertyAccessError,
    schema::{ComponentDescriptorExt, ComponentStructDescriptor, StructPropertyExt, SystemEpoch},
    transaction::Transaction,
    BaseComponent,
};
use ankurah_core_types::ComponentSet;
use ankurah_proto::{ComponentId, PropertyId};
use ankurah_stream::{Bindings, ComponentTuple, EntityView, ReadEntity};
#[doc(hidden)]
pub use ankurah_stream::{Insert, IntoEntity};
use std::future::Future;

/// A failure converting between Core and a stream.
#[derive(Debug, thiserror::Error)]
pub enum ConversionError {
    #[error("all views in a tuple must refer to the same Core entity")]
    MixedEntities,
    #[error(transparent)]
    Stream(#[from] ankurah_stream::Error),
    #[error(transparent)]
    Retrieval(#[from] RetrievalError),
    #[error(transparent)]
    Mutation(#[from] MutationError),
    #[error(transparent)]
    Property(#[from] PropertyAccessError),
}

/// Resolve the component and property IDs for `T` in this context's catalog.
/// This registers missing definitions under the same rules as a Core lookup.
///
/// Pass the result to [`ankurah_stream::Writer::with_bindings`] or [`ankurah_stream::Reader::with_bindings`].
/// Components with fixed IDs need no setup.
pub async fn bindings<T: Components>(context: &Context) -> Result<Bindings, ConversionError> {
    let mut bindings = Bindings::default();
    for descriptor in T::descriptors() {
        let (model, epoch) = context.0.schema_resolver().ensure_registered(descriptor).await.map_err(RetrievalError::from)?;
        bind_descriptor(&mut bindings, descriptor, model, epoch)?;
    }
    Ok(bindings)
}

fn bind_descriptor(
    bindings: &mut Bindings,
    descriptor: &ComponentStructDescriptor,
    model: ComponentId,
    epoch: SystemEpoch,
) -> Result<(), ConversionError> {
    let id = model.as_entity_id().ok_or(ankurah_stream::Error::Unbound(descriptor.name))?;
    bindings.bind_component(descriptor, *id)?;
    for property in descriptor.properties {
        let PropertyId::EntityId(id) = property.resolved_id(epoch)? else {
            return Err(ankurah_stream::Error::Unbound(property.name).into());
        };
        bindings.bind_property(property, id)?;
    }
    Ok(())
}

// Core owns the optional stream dependency. Select this impl here so
// the derive works for components built with Core alone, too.
#[doc(hidden)]
#[macro_export]
macro_rules! __impl_core_view_insert {
    ($view:ident, $component:ident) => {
        impl $crate::stream::IntoEntity<$view> for &$view {
            type Components = ($component,);
            type Error = $crate::stream::ConversionError;
            fn into_entity(self) -> ::std::result::Result<$crate::stream::Insert<Self::Components>, Self::Error> {
                $crate::stream::view_insert(self)
            }
        }
    };
}

#[doc(hidden)]
pub fn view_insert<V: View>(view: &V) -> Result<Insert<(V::Component,)>, ConversionError> {
    let components = (view.to_component()?,);
    entity_insert(view.entity(), components, [V::Component::descriptor()])
}

fn entity_insert<C: ComponentTuple>(
    entity: &Entity,
    components: C,
    descriptors: impl IntoIterator<Item = &'static ComponentStructDescriptor>,
) -> Result<Insert<C>, ConversionError> {
    let epoch = entity.system_epoch();
    let mut bindings = Bindings::default();
    for descriptor in descriptors {
        bind_descriptor(&mut bindings, descriptor, descriptor.component_id(epoch)?, epoch)?;
    }
    Ok(Insert { id: Some(entity.id()), components, bindings: Some(bindings) })
}

// A local marker lets Core implement the stream trait for borrowed tuples.
#[doc(hidden)]
pub struct CoreViews;

macro_rules! view_tuples {
    ($first:ident $(, $rest:ident)*) => {
        impl<$first: View $(, $rest: View)*> IntoEntity<CoreViews> for &($first, $($rest,)*) {
            type Components = ($first::Component, $($rest::Component,)*);
            type Error = ConversionError;

            #[allow(non_snake_case)]
            fn into_entity(self) -> Result<Insert<Self::Components>, Self::Error> {
                let ($first, $($rest,)*) = self;
                let entity = $first.entity();
                // Equal IDs can refer to different uncommitted versions of an entity.
                $(if $rest.entity() != entity { return Err(ConversionError::MixedEntities); })*
                entity_insert(
                    entity,
                    ($first.to_component()?, $($rest.to_component()?,)*),
                    [$first::Component::descriptor() $(, $rest::Component::descriptor())*],
                )
            }
        }
        view_tuples!($($rest),*);
    };
    () => {};
}
view_tuples!(A, B, C, D, E, F, G, H, I, J, K, L);

/// Save a stream view in a Core transaction. The caller commits the transaction.
///
/// Anonymous entities are created from the selected components. An identified entity
/// must already exist and keeps its current values unless the caller edits it.
/// References retain their targets without saving the referenced entities.
pub trait StreamEntityExt: ReadEntity + Sized {
    /// Save the component represented by this typed view.
    // The generated IntoEntity impl identifies C without decoding incoming fields.
    fn save<'a, C: Component>(&'a self, transaction: &Transaction) -> impl Future<Output = Result<C::View, ConversionError>>
    where &'a Self: IntoEntity<Self, Components = (C,)> {
        self.save_components::<C>(transaction)
    }

    /// Select one component or a tuple of components on this entity.
    /// Creation rejects duplicate components and overlapping property IDs.
    fn save_components<T: Components + ComponentSet<Tuple: ComponentTuple>>(
        &self,
        transaction: &Transaction,
    ) -> impl Future<Output = Result<T::Views, ConversionError>> {
        self.save_with::<T>(transaction, |_| Ok(()))
    }

    /// Save selected components and decide how to handle an existing entity.
    ///
    /// After checking required memberships, `on_existing` receives the transaction's
    /// current views. Incoming fields are ignored unless the callback applies them.
    /// The returned views reflect any edits. A callback error leaves staged edits intact.
    fn save_with<T: Components + ComponentSet<Tuple: ComponentTuple>>(
        &self,
        transaction: &Transaction,
        on_existing: impl FnOnce(&T::Views) -> Result<(), ConversionError>,
    ) -> impl Future<Output = Result<T::Views, ConversionError>> {
        async move {
            match self.with_entity(EntityView::entity_id) {
                Some(id) => {
                    self.with_entity(EntityView::require_understood::<T::Tuple>)?;
                    let views = transaction.get_views::<T>(id).await?;
                    on_existing(&views)?;
                    Ok(transaction.views::<T>(id)?.unwrap_or(views))
                }
                None => {
                    let components = self.with_entity(EntityView::get::<T>)?;
                    Ok(transaction.create_components(&components).await?)
                }
            }
        }
    }
}

impl<E: ReadEntity> StreamEntityExt for E {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        entity::LocalTrxEntity,
        policy::PermissiveAgent,
        schema::catalog::{SysModelRow, SysModelRowMut, SysPropertyRow},
        test_utils::TestStorage,
        Node,
    };
    use ankurah_core_types::{PropertyError, PropertyReader, PropertyWriter};
    use std::sync::Arc;

    // A handwritten component can reject View construction after its properties have initialized.
    struct Rejecting(SysModelRow);
    struct RejectingView;
    impl BaseComponent for Rejecting {
        fn descriptor() -> &'static ComponentStructDescriptor { SysModelRow::descriptor() }
        fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError> { self.0.write_properties(writer) }
        fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError> { SysModelRow::read_properties(reader).map(Self) }
    }
    impl Component for Rejecting {
        type View = RejectingView;
        type Mutable = SysModelRowMut;
        fn from_entity(entity: &Entity) -> Result<Self, RetrievalError> { SysModelRow::from_entity(entity).map(Self) }
        fn prepare_fields(
            &self,
            epoch: SystemEpoch,
        ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError> {
            self.0.prepare_fields(epoch)
        }
    }
    impl View for RejectingView {
        type Component = Rejecting;
        type Mutable = SysModelRowMut;
        fn entity(&self) -> &Entity { unreachable!("no View is constructed") }
        fn from_entity(_: crate::entity::EntityAndContext) -> Result<Self, RetrievalError> {
            Err(RetrievalError::Other("rejected by component".into()))
        }
        fn to_component(&self) -> Result<Rejecting, PropertyAccessError> { unreachable!("no View is constructed") }
    }

    #[tokio::test]
    async fn tuple_creation_rejects_shared_properties_and_failed_views_before_attachment() {
        let node = Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new());
        node.system.create().await.unwrap();
        let ctx = node.privileged_context();
        let trx = ctx.begin();
        let model = SysModelRow { label: "test.shared".into(), name: "Shared name".into() };
        let property = SysPropertyRow {
            name: "Shared name".into(),
            backend: "lww".into(),
            value_type: "string".into(),
            minted_for: None,
            target_model: None,
        };
        let draft = ctx.begin();
        let pending = draft.create(&model).await.unwrap();
        assert!(matches!(pending.add_components(property.clone()).await, Err(MutationError::SharedProperty(_))));
        draft.rollback();

        assert!(matches!(trx.create_components(&(model.clone(), property)).await, Err(MutationError::SharedProperty(_))));
        assert!(trx.entities.len() == 0);
        assert!(matches!(trx.create_components(&(Rejecting(model),)).await, Err(MutationError::RetrievalError(RetrievalError::Other(_)))));
        assert!(trx.entities.len() == 0, "failed View construction cannot leave an entity to commit");
        trx.commit().await.unwrap();
    }
}
