//! A proc macro's file input must invalidate Cargo's incremental build, even when no Rust
//! source changes. The consumer has no include macro of its own that could mask this defect.

use std::{fs, path::Path, process::Command};

const FIRST_MODEL: &str = r#"[WvcpyLR_a3jGrw9RGQDT4gWgbYBEqWFsIjAsDErDeek]
nonce: h485BSF77pZZDsTYRncKVJJn8IlgU6pXV1_Z7elj1mY, timestamp: 2026-11-30T20:29:45.830Z
lww: { label: "example.album", name: "Album" }, member: system:model
"#;

const SOURCE_MARKER: &str = "mint_rebuild_source_text_must_not_be_retained_in_the_executable";

fn run(directory: &Path) -> std::process::Output {
    Command::new(env!("CARGO"))
        .args(["run", "--quiet", "--offline"])
        .current_dir(directory)
        .env("CARGO_TARGET_DIR", directory.join("target"))
        .env("CARGO_BUILD_BUILD_DIR", directory.join("build"))
        .output()
        .expect("run the mint consumer")
}

#[test]
fn changing_or_removing_only_the_mint_rebuilds_the_component() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    fs::create_dir(directory.path().join("src"))?;
    let ankurah = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().join("ankurah");
    fs::write(
        directory.path().join("Cargo.toml"),
        format!(
            r#"[package]
name = "mint_rebuild_fixture"
version = "0.0.0"
edition = "2021"

[workspace]

[dependencies]
ankurah = {{ path = {ankurah:?}, features = ["derive"] }}
"#
        ),
    )?;
    fs::write(
        directory.path().join("src/main.rs"),
        r#"use ankurah::{Component, Model};

#[derive(Component)]
#[component(mint = "model.evpack", no_ffi)]
pub struct Album {}

fn main() {
    println!("{}", Album::descriptor().explicit_id.unwrap());
}
"#,
    )?;
    let mint = directory.path().join("src/model.evpack");
    fs::write(&mint, format!("// {SOURCE_MARKER}\n{FIRST_MODEL}"))?;
    let first = run(directory.path());
    assert!(first.status.success(), "{}", String::from_utf8_lossy(&first.stderr));
    assert_eq!(String::from_utf8(first.stdout)?.trim(), "WvcpyLR_a3jGrw9RGQDT4gWgbYBEqWFsIjAsDErDeek");
    let executable = directory.path().join("target/debug").join(format!("mint_rebuild_fixture{}", std::env::consts::EXE_SUFFIX));
    let binary = fs::read(executable)?;
    assert!(!binary.windows(SOURCE_MARKER.len()).any(|window| window == SOURCE_MARKER.as_bytes()), "the source text is not runtime data");

    let second_model = include_str!("minted/album.evpack").split("\n\n").next().unwrap();
    fs::write(&mint, second_model)?;
    let second = run(directory.path());
    assert!(second.status.success(), "{}", String::from_utf8_lossy(&second.stderr));
    let expected = second_model.lines().next().unwrap().trim_matches(['[', ']']);
    assert_eq!(String::from_utf8(second.stdout)?.trim(), expected, "changing only the mint updates the compiled descriptor");

    fs::remove_file(mint)?;
    let missing = run(directory.path());
    assert!(!missing.status.success(), "removing the mint must not run the previously built component");
    assert!(String::from_utf8_lossy(&missing.stderr).contains("there is no file"), "{}", String::from_utf8_lossy(&missing.stderr));
    Ok(())
}
