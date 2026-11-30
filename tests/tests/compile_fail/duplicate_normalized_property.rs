use ankurah::Component;
use serde::{Deserialize, Serialize};

#[allow(non_snake_case)]
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct DuplicateProperty {
    pub name: String,
    pub Name: String,
}

fn main() {}
