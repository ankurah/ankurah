//! Exchange selected components of one entity between Core and a stream.

use crate::{
    component::{Component, Components, View},
    context::Context,
    entity::Entity,
    error::{MutationError, RetrievalError},
    property::PropertyAccessError,
    schema::{ComponentDescriptorExt, ComponentStructDescriptor, NodeEpoch, StructPropertyExt},
    transaction::Transaction,
    BaseComponent,
};
use ankurah_core_types::{ComponentSet, PropertyError, PropertyReader, StructProperty, Value};
use ankurah_proto::{ComponentId, PropertyId};
use ankurah_stream::{Bindings, Borrowed, ComponentTuple, EntityView, Insert, IntoEntity, ReadEntity};
use std::collections::BTreeMap;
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
    epoch: NodeEpoch,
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

struct ExportFields {
    epoch: NodeEpoch,
    values: BTreeMap<(&'static str, PropertyId), Option<Value>>,
}

impl PropertyReader for ExportFields {
    fn read(&self, property: &StructProperty) -> Result<Option<Value>, PropertyError> {
        let id = property.resolved_id(self.epoch).map_err(|error| PropertyError::DeserializeError(Box::new(error)))?;
        self.values.get(&(property.backend, id)).cloned().ok_or(PropertyError::Missing)
    }
}

fn entity_insert<C: ComponentTuple>(
    entity: &Entity,
    descriptors: impl IntoIterator<Item = &'static ComponentStructDescriptor>,
    decode: impl FnOnce(&ExportFields) -> Result<C, PropertyError>,
) -> Result<Insert<C>, ConversionError> {
    let epoch = entity.node_epoch();
    let mut bindings = Bindings::default();
    let mut components = Vec::new();
    let mut fields = ExportFields { epoch, values: BTreeMap::new() };
    for descriptor in descriptors {
        let id = descriptor.component_id(epoch)?;
        bind_descriptor(&mut bindings, descriptor, id, epoch)?;
        components.push(id);
        for property in descriptor.properties {
            fields.values.insert((property.backend, property.resolved_id(epoch)?), None);
        }
    }
    entity.read_components(&components, &mut fields.values)?;
    let components = decode(&fields).map_err(PropertyAccessError::from)?;
    Ok(Insert { id: Some(entity.id()), components, bindings: Some(bindings) })
}

// A local marker lets Core implement the stream trait for views and tuples.
#[doc(hidden)]
pub struct CoreViews;

impl<V: View<Model: BaseComponent>> IntoEntity<CoreViews> for Borrowed<&V> {
    type Components = (V::Model,);
    type Error = ConversionError;

    fn into_entity(self) -> Result<Insert<Self::Components>, Self::Error> {
        entity_insert(self.0.entity(), [V::Model::descriptor()], |fields| Ok((V::Model::read_properties(fields)?,)))
    }
}

macro_rules! view_tuples {
    ($first:ident $(, $rest:ident)*) => {
        impl<$first: View<Model: BaseComponent> $(, $rest: View<Model: BaseComponent>)*> IntoEntity<CoreViews> for &($first, $($rest,)*) {
            type Components = ($first::Model, $($rest::Model,)*);
            type Error = ConversionError;

            #[allow(non_snake_case)]
            fn into_entity(self) -> Result<Insert<Self::Components>, Self::Error> {
                let ($first, $($rest,)*) = self;
                let entity = $first.entity();
                // Equal IDs can refer to different uncommitted versions of an entity.
                $(if $rest.entity() != entity { return Err(ConversionError::MixedEntities); })*
                entity_insert(
                    entity,
                    [$first::Model::descriptor() $(, $rest::Model::descriptor())*],
                    |fields| Ok(($first::Model::read_properties(fields)?, $($rest::Model::read_properties(fields)?,)*)),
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
        schema::catalog::{SysModelRow, SysPropertyRow},
        test_utils::TestStorage,
        Node,
    };
    use ankurah_core_types::{PropertyError, PropertyReader, PropertyWriter};
    use std::sync::Arc;

    #[derive(ankurah_derive::Component, Debug, PartialEq)]
    #[component(core_path = "crate", no_stream, no_ffi)]
    struct Price {
        amount: i64,
        #[active_type(LWW)]
        currency: String,
    }

    // Run with Core's stream feature alone, without ankurah-derive/stream.
    #[test]
    fn core_exports_single_views_and_tuples() {
        use ankurah_stream::Writer;
        let _ = Writer::<Vec<u8>>::insert::<_, &PriceView>;
        let _ = Writer::<Vec<u8>>::insert::<_, &(PriceView,)>;
    }

    #[tokio::test]
    async fn export_freezes_all_fields_before_decoding_the_first_component() -> anyhow::Result<()> {
        use crate::component::Mutable;
        let node = Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new());
        node.wait_ready().await?;
        let ctx = node.privileged_context();
        let trx = ctx.begin();
        let original = Price { amount: 100, currency: "USD".into() };
        let price = trx.create(&original).await?;
        let view = price.read()?;
        let export = entity_insert(view.entity(), [Price::descriptor()], |fields| {
            // Force an edit between two conversions without relying on thread timing.
            let amount = fields.read(&Price::descriptor().properties[0])?;
            price.amount().unwrap().set(&200).unwrap();
            price.currency().unwrap().set(&"EUR".to_owned()).unwrap();
            let currency = fields.read(&Price::descriptor().properties[1])?;
            use ankurah_core_types::Property;
            Ok((Price { amount: i64::from_value(amount)?, currency: String::from_value(currency)? },))
        })?;
        assert_eq!(export.components.0, original);
        assert_eq!(view.currency()?, "EUR");
        Ok(())
    }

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
        type Mutable = RejectingMut;
        fn from_entity(entity: &Entity) -> Result<Self, RetrievalError> { SysModelRow::from_entity(entity).map(Self) }
        fn prepare_fields(
            &self,
            epoch: NodeEpoch,
        ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError> {
            self.0.prepare_fields(epoch)
        }
    }
    struct RejectingMut(crate::entity::EntityAndContext<LocalTrxEntity>);
    impl crate::component::Mutable for RejectingMut {
        type Model = Rejecting;
        type View = RejectingView;
        fn entity(&self) -> &LocalTrxEntity { &self.0 }
        fn new(entity: crate::entity::EntityAndContext<LocalTrxEntity>) -> Result<Self, RetrievalError> { Ok(Self(entity)) }
        fn read(&self) -> Result<Self::View, RetrievalError> { self.0.view() }
    }
    impl View for RejectingView {
        type Model = Rejecting;
        type Mutable = RejectingMut;
        fn entity(&self) -> &Entity { unreachable!("no View is constructed") }
        fn from_entity(_: crate::entity::EntityAndContext) -> Result<Self, RetrievalError> {
            Err(RetrievalError::Other("rejected by component".into()))
        }
        fn to_model(&self) -> Result<Rejecting, PropertyAccessError> { unreachable!("no View is constructed") }
    }

    #[tokio::test]
    async fn tuple_creation_rejects_shared_properties_and_failed_views_before_attachment() {
        let node = Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new());
        node.wait_ready().await.unwrap();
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
