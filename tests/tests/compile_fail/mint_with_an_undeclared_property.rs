//! A struct declares every property its mint gives the model: one that left the title out
//! would create albums without it.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub year: Option<i64>,
}

fn main() {}
