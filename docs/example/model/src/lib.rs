use ankurah::Component;
use serde::{Deserialize, Serialize};

// liaison id=model
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Album {
    #[active_type(YrsString)]
    pub name: String,
    pub artist: String,
    pub year: i32,
}
// liaison end
