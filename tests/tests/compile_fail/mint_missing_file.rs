//! A struct that names a mint compiles only when the file stands beside it.

use ankurah::Component;

#[derive(Component, Debug)]
#[component(mint = "no_such_mint.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
}

fn main() {}
