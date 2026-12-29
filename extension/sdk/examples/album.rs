//! The host can forward a selected projection without interpreting Album.
use ankurah::{BaseComponent, Component, EntityId};
use ankurah_extension_sdk::{self as sdk, render::*, runtime::wire, ExtensionResult};
use std::collections::BTreeMap;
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

fn declaration() -> Declaration {
    let interests = Album::descriptor()
        .properties
        .iter()
        .map(|p| Interest { component: sdk::id::<Album>(), property: p.explicit_id.unwrap(), required: !p.optional })
        .collect();
    let variants =
        vec![Variant { key: "rich".into(), title: "Album card".into() }, Variant { key: "compact".into(), title: "Compact".into() }];
    Declaration { interests, variants }
}

pub fn cover_slot(entity: EntityId) -> MediaSlot {
    let property = Album::descriptor().properties.iter().find(|p| p.field == "cover").unwrap().explicit_id.unwrap();
    MediaSlot { entity, component: sdk::id::<Album>(), property }
}

impl Presenter for AlbumRenderer {
    fn present_batch(&mut self, batch: &Batch, _: &()) -> ExtensionResult<Reply> {
        let mut albums = BTreeMap::new();
        for projection in &batch.entities {
            if let Some(bytes) = &projection.data {
                albums.insert(projection.entity, wire::decode(bytes)?.entry_point()?.get::<Album>()?);
            }
        }
        let mut reply = Reply::default();
        for item in &batch.requests {
            let request = item.request;
            let Some(album) = albums.get(&item.entity) else {
                let reason = batch
                    .missing
                    .iter()
                    .find(|m| m.entity == item.entity && m.component == sdk::id::<Album>())
                    .map(|m| m.reason.clone())
                    .unwrap_or_else(|| "missing album".into());
                reply.answers.push(Answer::Declined(Declined { request, reason }));
                continue;
            };
            if !matches!(item.variant.as_str(), "rich" | "compact") {
                reply.answers.push(Answer::Declined(Declined { request, reason: "unrecognized variant".into() }));
                continue;
            }
            let rich = !item.name_only && item.variant == "rich";
            let slot = cover_slot(item.entity);
            let media = rich && batch.media.contains(&slot);
            reply.answers.push(Answer::Presented(Shown {
                request,
                name: album.title.clone(),
                under_name: if rich { album.artist.clone() } else { None },
                media_component: media.then_some(slot.component),
                media_property: media.then_some(slot.property),
            }));
            if rich {
                reply.lines.push((Row { request, position: 0 }, Line::Words(Words { text: item.label.clone(), quiet: true })));
                reply.lines.push((Row { request, position: 1 }, Line::Rule));
            }
        }
        Ok(reply)
    }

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
sdk::export!(render, AlbumRenderer, AlbumRenderer {}, metadata = declaration());
