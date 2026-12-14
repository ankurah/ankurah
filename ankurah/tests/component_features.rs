//! Check the public derive with each combination of `core` and `stream`.
#![cfg(feature = "derive")]

use ankurah::{BaseComponent, Component, Ref};

fn check_base<T: BaseComponent>() {}
#[cfg(all(feature = "stream", feature = "signals"))]
fn check_signals<V: ankurah::signals::Signal + ankurah::signals::Subscribe<V> + 'static>() {}
#[cfg(feature = "core")]
fn check_core<T: Component<View = V, Mutable = M>, V, M>() {}
#[cfg(feature = "stream")]
fn check_stream<T: ankurah::stream::StreamComponent<'static, View = V>, V>() {}

#[derive(Component)]
#[component(no_ffi)]
struct Artist {
    name: String,
    mentor: Option<Ref<Artist>>,
}

#[test]
fn component_views_match_enabled_features() {
    check_base::<Artist>();
    // The same descriptor must be available with or without Core.
    let fields = Artist::descriptor().properties;
    assert_eq!((fields[0].backend, fields[1].backend), ("yrs", "lww"));
    #[cfg(feature = "core")]
    check_core::<Artist, ArtistView, ArtistMut>();
    #[cfg(feature = "stream")]
    check_stream::<Artist, ArtistStreamView>();
    #[cfg(all(feature = "stream", feature = "signals"))]
    check_signals::<ArtistStreamView>();
}

#[derive(ankurah::Property, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "wasm", property(no_ffi))]
struct Body(String);

#[derive(Component)]
#[component(no_core)]
struct Message {
    text: Body,
}

#[derive(Component)]
#[component(no_stream, no_ffi)]
struct Record {
    name: String,
}

// The derive imports its views with a glob. A second glob makes any unwanted name ambiguous.
mod omitted {
    pub enum MessageView {}
    pub enum MessageMut {}
    pub enum RecordStreamView {}
}
use omitted::*;

#[test]
fn component_opt_outs_omit_only_the_requested_views() {
    let _: Option<(MessageView, MessageMut, RecordStreamView)> = None;
    check_base::<Message>();
    check_base::<Record>();
    #[cfg(feature = "core")]
    check_core::<Record, RecordView, RecordMut>();
    #[cfg(feature = "stream")]
    check_stream::<Message, MessageStreamView>();
}

#[derive(Component)]
#[cfg_attr(any(feature = "wasm", feature = "uniffi"), component(no_ffi))]
struct Movie {
    cast: String,
    take: i32,
    materialize: bool,
}

#[test]
fn getters_keep_their_names_when_they_overlap_view_helpers() {
    check_base::<Movie>();
    #[cfg(feature = "core")]
    let _ = (MovieView::cast, MovieView::cast_components::<MovieView>);
    #[cfg(feature = "stream")]
    let _ = (MovieStreamView::take, MovieStreamView::take_entity, MovieStreamView::materialize, MovieStreamView::materialize_component);
}

// This path only exists when Stream is enabled. The derive must ignore it otherwise.
#[cfg(feature = "stream")]
use ankurah::stream as custom_stream;

#[derive(Component)]
#[component(no_core, stream_path = "crate::custom_stream")]
struct Note {
    text: String,
}

#[test]
fn explicit_stream_path_respects_the_feature() {
    check_base::<Note>();
    #[cfg(feature = "stream")]
    check_stream::<Note, NoteStreamView>();
}

// A disabled runtime path must stay out of BaseComponent and its property types.
#[cfg(feature = "core")]
use ankurah::core as custom_core;

#[derive(ankurah::derive::Component)]
#[component(no_stream, no_ffi, core_path = "crate::custom_core")]
struct Metric {
    count: i32,
}

#[test]
fn explicit_core_path_respects_the_feature() {
    check_base::<Metric>();
    #[cfg(feature = "core")]
    check_core::<Metric, MetricView, MetricMut>();
}

#[cfg(all(feature = "core", feature = "stream"))]
#[test]
fn no_stream_still_exports_core_views() {
    use ankurah::stream::Writer;
    let _ = Writer::<Vec<u8>>::insert::<_, &RecordView>;
    let _ = Writer::<Vec<u8>>::insert::<_, &(RecordView,)>;
}
