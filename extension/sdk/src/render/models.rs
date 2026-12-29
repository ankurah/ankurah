//! Minted Stream components shared by the guest, host and discovery UI.
use ankurah::{Component, EntityId};

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/present-many.evpack")]
pub struct PresentMany {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/present-batch.evpack")]
pub struct PresentBatch {
    pub locale: String,
    pub records: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/present-reply.evpack")]
pub struct PresentReply {
    pub records: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/projection.evpack")]
pub struct Projection {
    pub entity: EntityId,
    pub data: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/appearance.evpack")]
pub struct Appearance {
    pub request: i64,
    pub entity: EntityId,
    pub label: String,
    pub variant: String,
    pub name_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/missing.evpack")]
pub struct Missing {
    pub entity: EntityId,
    pub component: EntityId,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/media-slot.evpack")]
pub struct MediaSlot {
    pub entity: EntityId,
    pub component: EntityId,
    pub property: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/shown.evpack")]
pub struct Shown {
    pub request: i64,
    pub name: String,
    pub under_name: Option<String>,
    pub media_component: Option<EntityId>,
    pub media_property: Option<EntityId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/declined.evpack")]
pub struct Declined {
    pub request: i64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/row.evpack")]
pub struct Row {
    pub request: i64,
    pub position: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/words.evpack")]
pub struct Words {
    pub text: String,
    pub quiet: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/rule.evpack")]
pub struct Rule {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/interest.evpack")]
pub struct Interest {
    pub component: EntityId,
    pub property: EntityId,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../../mints/render/variant.evpack")]
pub struct Variant {
    pub key: String,
    pub title: String,
}
