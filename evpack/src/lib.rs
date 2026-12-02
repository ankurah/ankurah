//! `.evpack` files: creation events written as text, so that a person reads what each holds, and
//! the text builds back into the same events, byte for byte.
//!
//! A file is a list of blocks, one for each event, with blank lines between them:
//!
//! ```text
//! [W_PUyePLDVZm5ly-2sTyWjIHyu4zihZ5QWcCUGG-mHY]
//! nonce: I-QnwMppDz-TldUGtuitFV23BYGElMoId6A_2Xdqs2s, timestamp: 2026-11-16T02:14:23.846Z
//! lww: { label: "cognition.intention", name: "Intention" }, member: system:model
//! ```
//!
//! A block's header is the id of the entity it creates, there to be checked against the
//! event built from the block. Its fields, `key: value`, stand on one line or several,
//! between commas or line breaks. `nonce`, `timestamp`, `member` and `id` are the
//! event's own fields; every other key names a property backend, whose operations for the
//! event are text that is run through the backend, `{ property: value, ... }`, or the bytes
//! of one operation in base64. A name, `$name` for an entity of the same file or
//! `name@file.evpack` for one of another, stands for the id of the entity whose `lww` values
//! hold that `label`, or else that `name`. Comments are `//` to the end of the line and
//! `/* ... */`.
//!
//! Only creation events are supported; a block with `parent` is rejected as an update.
//!
//! The reader knows no models: only Ankurah's built-in models and properties, by the names
//! Ankurah prints them by, and the two built-in properties that name an entity.
//!
//! This crate reads and writes the text and builds no event, so that the derive, which
//! `ankurah-core` depends on, can read a file too. Whoever builds a block's event checks that
//! it is the entity the header names.

mod genesis;
mod naming;
mod reading;
#[cfg(test)]
mod sample;
mod timestamp;
mod writing;

pub use genesis::{BackendOperations, Genesis, Operations, LWW};
pub use reading::{read, Block, Problem, ReadError};
pub use timestamp::TimestampError;
pub use writing::{write, WriteError};
