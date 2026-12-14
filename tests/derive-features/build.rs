// Exercise a Core derive on the host with a different feature set from the target.
#[derive(ankurah::Component)]
#[component(no_stream, no_ffi)]
struct Host {
    count: i32,
}

fn main() {
    #[cfg(feature = "host-stream")]
    let _ = ankurah::stream::Writer::<Vec<u8>>::insert::<_, &HostView>;
}
