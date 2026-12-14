//! Inputs to a writer insertion.
use crate::{Bindings, ComponentTuple, EntityId, Error, IntoComponentTuple};

/// One entity's identity and the components to include in the stream.
pub struct Insert<C: ComponentTuple> {
    /// A missing ID gives the entity a new anonymous slot.
    pub id: Option<EntityId>,
    pub components: C,
    /// IDs resolved by the source of a view.
    pub bindings: Option<Bindings>,
}

/// An input to [`Writer::insert`](crate::Writer::insert) or [`Writer::insert_entry_point`](crate::Writer::insert_entry_point).
/// The writer infers `Kind` from the argument.
///
/// Pass a component or a tuple of components for an anonymous entity. Pair
/// either with an existing ID to identify the entity. Passing `&view` copies
/// one component's current values and preserves its ID, if any. Pass a
/// borrowed tuple of Core views to copy several components of the same entity.
///
/// # Example
///
/// ```rust
/// # use ankurah::{Component, EntityId, Ref, stream::{SigningKey, Writer}};
/// # #[derive(Component)]
/// # #[component(mint = "../examples/artist.evpack")]
/// # pub struct Artist { name: String }
/// # #[derive(Component)]
/// # #[component(mint = "../examples/album.evpack")]
/// # pub struct Album { name: String, artist: Ref<Artist> }
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let signer = SigningKey::from_bytes(&[42; 32]);
/// # let album_id = EntityId::random();
/// let writer = Writer::in_memory(&signer);
/// let artist = writer.insert(Artist { name: "Muse".into() }).await?;
/// let album = Album { name: "Absolution".into(), artist: artist.r() };
/// let entry = writer.insert_entry_point((album_id, album)).await?;
///
/// assert_eq!(artist.entity_id(), None);
/// assert_eq!(entry.entity_id(), Some(album_id));
/// # writer.finish().await?;
/// # Ok(())
/// # }
/// ```
pub trait IntoEntity<Kind> {
    type Components: ComponentTuple;
    /// A view can also fail while reading its source.
    type Error: From<Error>;
    fn into_entity(self) -> Result<Insert<Self::Components>, Self::Error>;
}

// Distinguish (Artist, Label) from (EntityId, Artist) without overlapping
// blanket implementations. The markers never need to be constructed.
pub struct Anonymous<C>(C);
pub struct Identified<C>(C);

// Core can implement IntoEntity for Borrowed<&V> with its own marker.
// Rust's orphan rules prevent it from implementing the trait for &V directly.
#[doc(hidden)]
pub struct Borrowed<T>(pub T);

impl<'a, V, K> IntoEntity<Borrowed<K>> for &'a V
where Borrowed<&'a V>: IntoEntity<K>
{
    type Components = <Borrowed<&'a V> as IntoEntity<K>>::Components;
    type Error = <Borrowed<&'a V> as IntoEntity<K>>::Error;

    fn into_entity(self) -> Result<Insert<Self::Components>, Self::Error> { Borrowed(self).into_entity() }
}

impl<C: ComponentTuple, T: IntoComponentTuple<C>> IntoEntity<Anonymous<C>> for T {
    type Components = C;
    type Error = Error;
    fn into_entity(self) -> Result<Insert<C>, Error> { Ok(Insert { id: None, components: self.into_tuple(), bindings: None }) }
}

impl<C: ComponentTuple, T: IntoComponentTuple<C>> IntoEntity<Identified<C>> for (EntityId, T) {
    type Components = C;
    type Error = Error;
    fn into_entity(self) -> Result<Insert<C>, Error> { Ok(Insert { id: Some(self.0), components: self.1.into_tuple(), bindings: None }) }
}

impl<C: ComponentTuple> IntoEntity<Self> for Insert<C> {
    type Components = C;
    type Error = Error;
    fn into_entity(self) -> Result<Self, Error> { Ok(self) }
}
