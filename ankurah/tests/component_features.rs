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
#[property(no_ffi)]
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
