//! Manifold-style presentation. The host owns identity, selection, layout and caching.
mod batch;
mod declaration;
mod models;
use crate::{Error, ExtensionResult};
use ankurah::{Component, EntityId};
pub use batch::{Answer, Batch, Line, Reply};
pub use declaration::Declaration;
pub use models::*;
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/render/entity-renderer.evpack")]
pub struct EntityRenderer {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/render/present.evpack")]
pub struct Present {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/render/render-request.evpack")]
pub struct RenderRequest {
    pub entity: EntityId,
    pub occurrence: i64,
    pub revision: i64,
    pub label: String,
    pub projection: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/render/presentation.evpack")]
pub struct Presentation {
    pub occurrence: i64,
    pub revision: i64,
    pub heading: String,
    pub detail: Option<String>,
    pub image: Option<EntityId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/render/render-target.evpack")]
pub struct RenderTarget {
    pub instance: EntityId,
    pub component: EntityId,
    pub label: Option<String>,
}

impl RenderTarget {
    /// A discovery hint. The host still authorizes the actual projection.
    pub fn matches(&self, instance: EntityId, components: &[EntityId], label: &str) -> bool {
        self.instance == instance && components.contains(&self.component) && self.label.as_deref().is_none_or(|l| l == label)
    }
}

fn correlate(request: &RenderRequest, value: &Presentation) -> ExtensionResult<()> {
    if request.occurrence != value.occurrence || request.revision != value.revision {
        return Err(Error::Stale);
    }
    if value.heading.len() > 4096 || value.detail.as_ref().is_some_and(|s| s.len() > 16384) {
        return Err(Error::Budget);
    }
    Ok(())
}

extension_type! {
    Presenter, EntityRenderer, (),
    present: Present(RenderRequest) -> Presentation, output = correlate;
    present_batch: PresentMany(Batch) -> Reply, input = batch::validate, output = batch::correlate;
}
