//! The target has no `ankurah` dependency. Paths to either runtime must work independently.

use ankurah_derive::Component;

#[derive(Component)]
#[component(core_path = "::ankurah_core", stream_path = "::ankurah_stream", no_ffi)]
struct Item {
    count: i32,
    name: String,
}

#[test]
fn both_views_work_with_direct_paths() {
    fn check<T>()
    where T: ankurah_core::Component<View = ItemView, Mutable = ItemMut>
            + ankurah_stream::StreamComponent<'static, View = ItemStreamView<'static>> {
    }
    check::<Item>();
}

#[derive(Component)]
#[component(core_path = "::ankurah_core", no_ffi)]
struct Count {
    value: i32,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream")]
struct Message {
    text: String,
}

#[test]
fn explicit_paths_do_not_require_a_facade_for_other_features() { let _: Option<(CountView, CountMut, MessageStreamView<'_>)> = None; }

#[cfg(feature = "target-stream")]
#[test]
fn core_exports_work_with_direct_paths() {
    use ankurah_stream::Writer;
    let _ = Writer::<Vec<u8>>::insert::<_, &CountView>;
    let _ = Writer::<Vec<u8>>::insert::<_, &(CountView,)>;
}
