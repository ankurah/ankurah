//! A mint gives the model its label and its id, so the struct states neither.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack", label = "album")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
}

fn main() {}
