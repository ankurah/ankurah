//! `album.evpack` with the model's name edited by hand, so that the file's first block is another
//! entity than its header names. The derive builds each block's event as the struct compiles,
//! and refuses it.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "mint_edited_by_hand.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub year: Option<i64>,
}

fn main() {}
