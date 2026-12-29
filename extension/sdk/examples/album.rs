//! The host can forward a selected projection without interpreting Album.
use ankurah::{Component, EntityId};
use ankurah_extension_sdk::{self as sdk, render::*, runtime::wire, ExtensionResult};
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/album-renderer.evpack")]
pub struct AlbumRenderer {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/album.evpack")]
pub struct Album {
    pub title: String,
    pub artist: Option<String>,
    pub cover: Option<EntityId>,
}

pub fn target() -> RenderTarget { RenderTarget { instance: sdk::id::<AlbumRenderer>(), component: sdk::id::<Album>(), label: None } }

impl Renderer for AlbumRenderer {
    fn present(&mut self, request: &RenderRequest, _: &()) -> ExtensionResult<Presentation> {
        let album = wire::decode(&request.projection)?.entry_point()?.get::<Album>()?;
        Ok(Presentation {
            occurrence: request.occurrence,
            revision: request.revision,
            heading: album.title,
            detail: album.artist,
            image: if request.label == "compact" { None } else { album.cover },
        })
    }
}
sdk::export!(render, AlbumRenderer, AlbumRenderer {});
