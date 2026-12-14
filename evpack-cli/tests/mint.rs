//! `evpack mint`, run as a person runs it.

use std::{
    collections::BTreeMap,
    path::Path,
    process::{Command, Output, Stdio},
};

use ankurah_core::{
    proto::{ComponentId, PropertyId, SystemComponent, SystemProperty},
    value::Value,
};
use ankurah_evpack::{BackendOperations, Genesis, Operations, LWW};

fn evpack(arguments: &[&str]) -> Output { Command::new(env!("CARGO_BIN_EXE_evpack")).args(arguments).output().unwrap() }

fn errors(output: &Output) -> String { String::from_utf8_lossy(&output.stderr).into_owned() }

/// A model with a `title` and a `year` that an entity may lack.
const ALBUM: [&str; 9] =
    ["mint", "--label", "example.album", "--name", "Album", "--property", "title:lww:string", "--property", "year:lww:i64:optional"];

/// What a definition states: the system's model it is a member of, and its values.
fn definition<const N: usize>(model: SystemComponent, values: [(SystemProperty, Option<Value>); N]) -> Operations {
    let values = values.into_iter().map(|(property, value)| (PropertyId::System(property), value)).collect();
    Operations {
        backends: BTreeMap::from([(LWW.to_owned(), BackendOperations::Values(values))]),
        memberships: vec![ComponentId::System(model)],
    }
}

fn text(text: &str) -> Option<Value> { Some(Value::String(text.to_owned())) }

fn id(genesis: &Genesis) -> Option<Value> { Some(Value::Ref(genesis.entity)) }

#[test]
fn mint_prints_the_definitions_of_the_model_its_arguments_declare() {
    use SystemProperty::*;
    let printed = evpack(&ALBUM);
    assert!(printed.status.success(), "{}", errors(&printed));
    let printed = String::from_utf8(printed.stdout).unwrap();
    let file = [(Path::new("album.evpack"), printed.as_str())];
    let stated: Vec<Genesis> = ankurah_evpack::read(&file).unwrap().remove(0).into_iter().map(|block| block.genesis).collect();
    let [model, title, title_link, year, year_link] = &stated[..] else { panic!("{printed}") };
    assert_eq!(model.operations, definition(SystemComponent::Model, [(Label, text("example.album")), (Name, text("Album"))]));
    let property = |name, value_type| {
        let values =
            [(Name, text(name)), (Backend, text("lww")), (ValueType, text(value_type)), (MintedFor, id(model)), (TargetModel, None)];
        definition(SystemComponent::Property, values)
    };
    let link = |property, optional| {
        definition(SystemComponent::ModelProperty, [(Model, id(model)), (Property, id(property)), (Optional, Some(Value::Bool(optional)))])
    };
    assert_eq!((&title.operations, &title_link.operations), (&property("title", "string"), &link(title, false)));
    assert_eq!((&year.operations, &year_link.operations), (&property("year", "i64"), &link(year, true)));
}

#[test]
fn mint_writes_a_new_file_and_never_replaces_one() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("album.evpack");
    let arguments = [&ALBUM[..], &["--out", file.to_str().unwrap()]].concat();

    let written = evpack(&arguments);
    assert!(written.status.success() && written.stdout.is_empty(), "{}", errors(&written));
    let kept = std::fs::read_to_string(&file).unwrap();
    assert_eq!(ankurah_evpack::read(&[(file.as_path(), kept.as_str())]).unwrap()[0].len(), 5);

    let again = evpack(&arguments);
    assert!(!again.status.success() && errors(&again).contains("exists, and a file is never replaced"), "{}", errors(&again));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), kept);
}

#[test]
fn mint_refuses_a_property_that_no_node_could_keep_or_that_is_not_fully_stated() {
    let refused = |property, reason: &str| {
        let refused = evpack(&["mint", "--label", "example.album", "--name", "Album", "--property", property]);
        assert!(!refused.status.success() && refused.stdout.is_empty(), "{property}");
        assert!(errors(&refused).contains(reason), "{property}: {}", errors(&refused));
    };
    refused("title:crdt:string", "names the backend `crdt`");
    refused("title:lww:text", "names the value type `text`");
    refused("title:lww", "NAME:BACKEND:VALUE_TYPE");
    refused("title:lww:string:required", "NAME:BACKEND:VALUE_TYPE:optional");
    refused(":lww:string", "are each given");
    refused("releaseYear:lww:i64", "in lower case, `releaseyear`");
}

#[test]
fn concurrent_mints_publish_exactly_one_complete_file() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("album.evpack");
    let children: Vec<_> = (0..3)
        .map(|_| {
            Command::new(env!("CARGO_BIN_EXE_evpack"))
                .args(ALBUM)
                .arg("--out")
                .arg(&file)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let outputs: Vec<_> = children.into_iter().map(|child| child.wait_with_output().unwrap()).collect();
    assert_eq!(outputs.iter().filter(|output| output.status.success()).count(), 1);
    for output in outputs.iter().filter(|output| !output.status.success()) {
        assert!(errors(output).contains("exists, and a file is never replaced"), "{}", errors(output));
    }
    let text = std::fs::read_to_string(&file).unwrap();
    assert_eq!(ankurah_evpack::read(&[(file.as_path(), text.as_str())]).unwrap()[0].len(), 5);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1, "temporary files are removed");
}

#[test]
fn a_failed_publication_keeps_the_destination_and_removes_the_temporary_file() {
    let directory = tempfile::tempdir().unwrap();
    let destination = directory.path().join("album.evpack");
    std::fs::create_dir(&destination).unwrap();
    let marker = destination.join("kept");
    std::fs::write(&marker, "existing contents").unwrap();

    let output = evpack(&[&ALBUM[..], &["--out", destination.to_str().unwrap()]].concat());
    assert!(!output.status.success(), "a directory cannot be replaced by a mint");
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "existing contents");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1, "temporary files are removed");
}

#[test]
fn an_output_name_without_a_directory_is_created_in_the_current_directory() {
    let directory = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_evpack"))
        .args(ALBUM)
        .args(["--out", "album.evpack"])
        .current_dir(directory.path())
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", errors(&output));
    let file = directory.path().join("album.evpack");
    let text = std::fs::read_to_string(&file).unwrap();
    assert_eq!(ankurah_evpack::read(&[(file.as_path(), text.as_str())]).unwrap()[0].len(), 5);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
}
