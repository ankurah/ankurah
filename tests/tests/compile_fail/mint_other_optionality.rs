//! The mint lets an entity lack the album's year, so a struct that requires it disagrees
//! with its mint.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub year: i64,
}

fn main() {}
