use super::{Component, ComponentViews, MutableBorrow};
use crate::{
    context::Context,
    entity::{Entity, LocalTrxEntity},
    error::RetrievalError,
    property::PropertyAccessError,
    schema::{ComponentStructDescriptor, SystemEpoch},
    transaction::Transaction,
    ComponentId,
};

/// One component or a tuple of up to twelve components on a single entity.
pub trait Components: sealed::Sealed + Sized {
    /// The corresponding view or tuple of views.
    type Views: ComponentViews;
    /// The corresponding mutable borrow or tuple of mutable borrows.
    type Mutables<'trx>;

    /// View the entity through each selected component, in order.
    fn views(entity: &Entity, context: &Context) -> Result<Self::Views, RetrievalError> { entity.cast(context) }

    #[doc(hidden)]
    fn mutables<'trx>(transaction: &'trx Transaction, entity: &LocalTrxEntity) -> Result<Self::Mutables<'trx>, RetrievalError>;
}

mod sealed {
    use super::*;

    pub trait Sealed {
        fn descriptors() -> Vec<&'static ComponentStructDescriptor>;
        fn initialize_fields(&self, entity: &LocalTrxEntity, epoch: SystemEpoch) -> Result<(), PropertyAccessError>;
        fn initialize_new(&self, entity: &LocalTrxEntity, models: &[ComponentId], epoch: SystemEpoch) -> Result<(), PropertyAccessError> {
            self.initialize_fields(entity, epoch)?;
            entity.stage_memberships(models)?;
            Ok(())
        }
    }
}

impl<C: Component> sealed::Sealed for C {
    fn descriptors() -> Vec<&'static ComponentStructDescriptor> { vec![C::descriptor()] }
    fn initialize_fields(&self, entity: &LocalTrxEntity, epoch: SystemEpoch) -> Result<(), PropertyAccessError> {
        self.prepare_fields(epoch)?(entity)
    }
    fn initialize_new(&self, entity: &LocalTrxEntity, models: &[ComponentId], epoch: SystemEpoch) -> Result<(), PropertyAccessError> {
        self.initialize_new_entity(entity, models[0], epoch)
    }
}

impl<C: Component> Components for C {
    type Views = C::View;
    type Mutables<'trx> = MutableBorrow<'trx, C::Mutable>;

    fn mutables<'trx>(transaction: &'trx Transaction, entity: &LocalTrxEntity) -> Result<Self::Mutables<'trx>, RetrievalError> {
        if !entity.belongs_to(transaction) {
            return Err(PropertyAccessError::Uncommitted.into());
        }
        MutableBorrow::new(transaction, entity.clone())
    }
}

macro_rules! components {
    ($($name:ident $index:tt),+) => {
        impl<$($name: Component),+> sealed::Sealed for ($($name,)+) {
            fn descriptors() -> Vec<&'static ComponentStructDescriptor> { vec![$($name::descriptor()),+] }
            fn initialize_fields(&self, entity: &LocalTrxEntity, epoch: SystemEpoch) -> Result<(), PropertyAccessError> {
                let writes = ($(self.$index.prepare_fields(epoch)?,)+);
                $(writes.$index(entity)?;)+
                Ok(())
            }
        }

        impl<$($name: Component),+> Components for ($($name,)+) {
            type Views = ($($name::View,)+);
            type Mutables<'trx> = ($(MutableBorrow<'trx, $name::Mutable>,)+);

            fn mutables<'trx>(transaction: &'trx Transaction, entity: &LocalTrxEntity) -> Result<Self::Mutables<'trx>, RetrievalError> {
                Ok(($($name::mutables(transaction, entity)?,)+))
            }
        }
    };
}
components!(A 0);
components!(A 0, B 1);
components!(A 0, B 1, C 2);
components!(A 0, B 1, C 2, D 3);
components!(A 0, B 1, C 2, D 3, E 4);
components!(A 0, B 1, C 2, D 3, E 4, F 5);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10);
components!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11);
