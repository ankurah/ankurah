use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
struct Album {
    #[active_type(YrsString)]
    title: String,
    #[active_type(LWW)]
    year: Option<i64>,
}

fn main() {}
