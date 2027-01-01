use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
struct Album {
    #[active_type(LWW)]
    title: String,
    #[active_type(LWW)]
    year: Option<String>,
}

#[derive(Component)]
#[component(no_core, mint = "../minted/album.evpack")]
struct DetachedAlbum {
    title: String,
    year: Option<String>,
}

fn main() {}
