//! A mint gives each property its id, so no field states one.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "../minted/album.evpack")]
pub struct Album {
    #[active_type(LWW)]
    #[property(id = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")]
    pub title: String,
    #[active_type(LWW)]
    pub year: Option<i64>,
}

fn main() {}
