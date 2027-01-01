//! A mint cannot claim a reserved system label.

use ankurah::Component;
use serde::{Deserialize, Serialize};

#[allow(non_camel_case_types)]
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Reserved {
    pub name: String,
}

fn main() {}
