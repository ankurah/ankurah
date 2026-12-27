use super::{Entity, LocalTrxEntity};
use crate::schema::StructPropertyExt;
use crate::{
    component::{Component, View},
    context::Context,
    error::RetrievalError,
    property::PropertyAccessError,
};
use ankurah_core_types::{Ref, ViewRef};

/// An entity and the context used to follow its references.
#[derive(Debug, Clone)]
pub struct EntityAndContext<E = Entity> {
    entity: E,
    // Custom views can forward the pair without gaining direct access to the session.
    pub(super) context: Context,
}

impl<E> EntityAndContext<E> {
    pub(crate) fn new(entity: E, context: Context) -> Self { Self { entity, context } }
}

impl<E> std::ops::Deref for EntityAndContext<E> {
    type Target = E;
    fn deref(&self) -> &E { &self.entity }
}

// Two views of the same entity are equal even when their callers have different permissions.
impl<E: PartialEq> PartialEq for EntityAndContext<E> {
    fn eq(&self, other: &Self) -> bool { self.entity == other.entity }
}

// The derive generates Mutable::read in downstream crates. This helper lets
// it construct a view while keeping the transaction's context private.
impl EntityAndContext<LocalTrxEntity> {
    /// Read the pending entity through its transaction's context.
    pub fn view<V: View>(&self) -> Result<V, RetrievalError> {
        V::from_entity(EntityAndContext::new(self.entity.read(), self.context.clone()))
    }
}

impl EntityAndContext {
    /// Walk this entity's history using its originating context.
    pub fn history(&self) -> super::EntityHistoryView { self.entity.history(&self.context) }

    /// Read the field's current reference, if any.
    /// Await the returned `ViewRef` to load the referenced view.
    ///
    /// A custom resolver cannot use a field read to obtain the caller's context.
    /// ```compile_fail,E0277
    /// use ankurah_core::{context::Context, entity::EntityAndContext, schema::StructProperty};
    /// use ankurah_core_types::{Ref, RefResolver};
    ///
    /// struct Other;
    /// impl RefResolver<Other> for Context {
    ///     type Output = Context;
    ///     type Future = std::future::Ready<Self::Output>;
    ///     fn resolve_ref(&self, _: Ref<Other>) -> Self::Future { std::future::ready(self.clone()) }
    /// }
    /// fn read(entity: &EntityAndContext, field: &StructProperty) {
    ///     let _ = entity.read_reference::<Other>(field);
    /// }
    /// ```
    #[doc(hidden)]
    pub fn read_reference<C: Component>(
        &self,
        field: &crate::schema::StructProperty,
    ) -> Result<Option<ViewRef<C, Context>>, PropertyAccessError>
    where
        C::View: 'static,
    {
        Ok(field.read::<Option<Ref<C>>>(&self.entity)?.map(|reference| ViewRef::new(reference, self.context.clone())))
    }
}
