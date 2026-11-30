//! An explicit-id binding must use the canonical URL-safe no-pad spelling;
//! unused bits in the final symbol may not create aliases for one EntityId.

use ankurah::Component;
use serde::{Deserialize, Serialize};

#[derive(Component, Debug, Serialize, Deserialize)]
pub struct NoncanonicalIdModel {
    // The canonical spelling of thirty-two zero bytes ends in `A`; setting
    // only the unused trailing bits, making it `B`, must be rejected.
    #[property(id = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB")]
    pub label: String,
}

fn main() {}
