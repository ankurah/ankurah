use ankurah_extensions::{host::*, *};
use ankurah_stream::SigningKey;
use std::time::{Duration, Instant};

#[path = "../../examples/uppercase.rs"]
pub mod uppercase;
use uppercase::{FormatInput, FormatOutput};

fn mint(text: &str) -> EntityId {
    let id = text.lines().next().unwrap();
    EntityId::from_base64(&id[1..id.len() - 1]).unwrap()
}
pub fn kind() -> EntityId { mint(include_str!("../../mints/formatter.evpack")) }
pub fn instance() -> EntityId { mint(include_str!("../../mints/uppercase.evpack")) }
pub fn verb() -> Verb {
    Verb {
        id: mint(include_str!("../../mints/format.evpack")),
        arguments: Contract::of::<FormatInput>().unwrap(),
        returns: Contract::of::<FormatOutput>().unwrap(),
    }
}
pub fn description() -> Description { Description::new(instance(), vec![ExtensionType { id: kind(), verbs: vec![verb()] }]) }
pub fn selection<'a>(v: &'a Verb, scope: u8, config: &[u8]) -> Selection<'a> {
    Selection {
        kind: kind(),
        expected: v,
        instance: Some(instance()),
        pin: None,
        scope: EntityId::from_bytes([scope; 32]),
        config: config.to_vec(),
    }
}
pub fn deadline() -> Instant { Instant::now() + Duration::from_secs(5) }
pub fn input(text: &str) -> Vec<u8> { wire::encode(&SigningKey::from_bytes(&[4; 32]), (FormatInput { text: text.into() },)).unwrap() }
pub fn output(reply: &[u8]) -> String { wire::decode(reply).unwrap().entry_point().unwrap().get::<FormatOutput>().unwrap().formatted }
