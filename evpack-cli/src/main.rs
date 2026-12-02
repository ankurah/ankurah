//! `evpack`, the command that makes `.evpack` files.
//!
//! The command uses core's catalog row initializers to mint definitions, and `ankurah-evpack`
//! to write their text.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod mint;

#[derive(Parser)]
#[command(name = "evpack", version, about = "Makes .evpack files: Ankurah events written as text")]
struct Evpack {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Mints the definitions of a model, as the blocks of an .evpack file
    ///
    /// The definitions are the model's own, each property's, and the link that gives the model
    /// each property. They name no system, so every node that holds them, in any system, holds
    /// the same model, with the same ids. They are new entities every time: mint a model once
    /// and keep its file.
    Mint(mint::Mint),
}

fn main() -> ExitCode {
    let done = match Evpack::parse().command {
        Command::Mint(mint) => mint.run(),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("evpack: {error}");
            ExitCode::FAILURE
        }
    }
}
