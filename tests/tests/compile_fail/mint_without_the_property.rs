//! Each field takes its property from the mint by name, so a field the mint defines no
//! property for is refused.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub artist: String,
}

fn main() {}
