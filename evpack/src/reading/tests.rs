use super::*;
use crate::{sample, TimestampError};
use ankurah_core_types::SystemComponent;

/// A path for the sample to be read under.
fn path() -> &'static Path { Path::new("cognition/intention.evpack") }

fn read_one(text: &str) -> Result<Vec<Genesis>, ReadError> {
    read(&[(path(), text)]).map(|mut files| files.remove(0).into_iter().map(|block| block.genesis).collect())
}

fn refused(text: &str) -> ReadError { read_one(text).unwrap_err() }

fn ids(blocks: &[Block]) -> Vec<EntityId> { blocks.iter().map(|block| block.genesis.entity).collect() }

#[test]
fn the_writers_layout_reads_as_the_geneses_it_states_each_at_its_headers_line() {
    let blocks = read(&[(path(), sample::TEXT)]).unwrap().remove(0);
    assert_eq!(blocks.iter().map(|block| block.line).collect::<Vec<_>>(), [1, 5, 16]);
    assert_eq!(blocks.into_iter().map(|block| block.genesis).collect::<Vec<_>>(), sample::geneses());
}

/// Fields in another order, on one line or several, between commas or line breaks; the
/// values in another order; comments, an `id`, an id where the writer writes a name, and
/// a name with its own file.
#[test]
fn another_layout_the_rules_allow_reads_as_the_same_geneses() {
    let [model, title, link] = sample::ids();
    let text = format!(
        r#"
// The model.
[{model}] // its id
timestamp: 2026-11-16T02:14:23.846Z, member: system:model, nonce: I-QnwMppDz-TldUGtuitFV23BYGElMoId6A_2Xdqs2s
lww: {{ name: "Intention"
  label: "cognition.intention" }}


/* The property, a field to a line,
   with a comment among its values. */
[{title}]
nonce:9A4Pp2oT0O6ta-C2h3YWmfnX0KP5ZXTU9F8neXdS5fE
timestamp: 2026-11-16T02:14:23.846Z
id: {title}
lww: {{ name: "title", backend: "lww", /* its type */ value_type: "string", minted_for: {model}, target_model: none }}
member: system:property

[{link}]
member: system:model-property, nonce: gOYRvkWA5GYFz6xHvhJ8hw9kZEbkD0OGDCWXXgUkN1s, timestamp: 2026-11-16T02:14:23.846Z, lww: {{
    property: $title,
    model: cognition.intention@intention.evpack
    optional: false }}
"#
    );
    // The values keep the order written, so they are compared as the sets they are.
    let sorted = |mut geneses: Vec<Genesis>| {
        for genesis in &mut geneses {
            for operations in genesis.operations.backends.values_mut() {
                if let BackendOperations::Values(values) = operations {
                    values.sort_by_key(|(property, _)| *property);
                }
            }
        }
        geneses
    };
    assert_eq!(sorted(read_one(&text).unwrap()), sorted(sample::geneses()));
}

/// The file that refers comes first, and names the other through a parent directory.
#[test]
fn a_name_with_a_file_refers_to_an_entity_of_that_file_by_a_path_from_the_one_that_refers() {
    let (model, rest) = sample::TEXT.split_once("\n\n").unwrap();
    let rest = rest.replace("$cognition.intention", "cognition.intention@../cognition/model.evpack");
    let files = read(&[(Path::new("other/title.evpack"), &rest), (Path::new("cognition/model.evpack"), model)]).unwrap();
    let [model, title, link] = sample::ids();
    assert_eq!((ids(&files[0]), ids(&files[1])), (vec![title, link], vec![model]));
    assert_eq!(files[0][0].genesis, sample::geneses()[1], "the name reads as the id in the other file's header");
}

/// Nothing here builds an event, so a name reads as its block's header even where the
/// block refers to itself, which no event can: whoever builds the events refuses that.
#[test]
fn a_name_reads_as_the_id_in_the_header_of_the_block_it_stands_for() {
    let id = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let text =
        format!("[{id}]\nnonce: {id}, timestamp: 1970-01-01T00:00:00.000Z\nlww: {{\n    label: \"loop\"\n    minted_for: $loop\n}}\n");
    let own = (PropertyId::System(ankurah_core_types::SystemProperty::MintedFor), Some(Value::Ref(EntityId::from_base64(id).unwrap())));
    assert!(matches!(&read_one(&text).unwrap()[0].operations.backends[LWW], BackendOperations::Values(values) if values[1] == own));
}

#[test]
fn a_file_given_under_two_paths_that_are_one_is_refused_naming_both() {
    let (model, _) = sample::TEXT.split_once("\n\n").unwrap();
    let error = read(&[(Path::new("a/model.evpack"), model), (Path::new("a/b/../model.evpack"), "")]).unwrap_err();
    assert_eq!(error.path, Path::new("a/b/../model.evpack"));
    assert!(matches!(&error.problem, Problem::SecondFile { first } if first == Path::new("a/model.evpack")), "{error}");
}

#[test]
fn a_second_genesis_of_an_entity_in_a_read_is_refused_naming_both_places() {
    let (model, _) = sample::TEXT.split_once("\n\n").unwrap();
    let again = format!("// Again.\n{model}");
    let error = read(&[(Path::new("first.evpack"), model), (Path::new("again/second.evpack"), &again)]).unwrap_err();
    assert_eq!((error.path.as_path(), error.line), (Path::new("again/second.evpack"), 2));
    let first = |path: &Path| path == Path::new("first.evpack");
    assert!(
        matches!(&error.problem, Problem::SecondGenesis { entity, first: path, first_line: 1 } if *entity == sample::ids()[0] && first(path)),
        "{error}"
    );
}

#[test]
fn a_block_without_a_nonce_or_a_timestamp_or_with_a_key_twice_is_refused_naming_the_line() {
    let no_nonce = sample::TEXT.replacen("nonce: I-QnwMppDz-TldUGtuitFV23BYGElMoId6A_2Xdqs2s, ", "", 1);
    assert!(matches!(refused(&no_nonce), ReadError { line: 1, problem: Problem::MissingNonce, .. }));
    let no_timestamp = sample::TEXT.replacen(", timestamp: 2026-11-16T02:14:23.846Z", "", 1);
    assert!(matches!(refused(&no_timestamp), ReadError { line: 1, problem: Problem::MissingTimestamp, .. }));
    let timestamp_twice =
        sample::TEXT.replacen("member: system:property", "member: system:property, timestamp: 2026-11-16T02:14:23.846Z", 1);
    assert!(matches!(refused(&timestamp_twice), ReadError { line: 14, problem: Problem::RepeatedKey("timestamp"), .. }));
    let lww_twice = sample::TEXT.replacen("member: system:model\n", "member: system:model\nlww: {}\n", 1);
    assert!(matches!(refused(&lww_twice), ReadError { line: 4, problem: Problem::RepeatedBackend(backend), .. } if backend == "lww"));
}

/// Two memberships are added in the order written, which makes the event another.
#[test]
fn member_may_repeat_and_keeps_the_order_written() {
    let both = sample::TEXT.replacen("member: system:model\n", "member: system:property, member: system:model\n", 1);
    let memberships = read_one(&both).unwrap().remove(0).operations.memberships;
    assert_eq!(memberships, [ComponentId::System(SystemComponent::Property), ComponentId::System(SystemComponent::Model)]);
}

#[test]
fn a_block_with_a_parent_is_refused_as_an_update() {
    let update = sample::TEXT.replacen("member: system:model\n", &format!("member: system:model, parent: {}\n", sample::ids()[1]), 1);
    assert!(matches!(refused(&update), ReadError { line: 3, problem: Problem::Update, .. }));
}

#[test]
fn an_id_other_than_the_header_is_refused() {
    let [model, title, _] = sample::ids();
    let error = refused(&sample::TEXT.replacen("846Z\nlww", &format!("846Z\nid: {title}\nlww"), 1));
    assert!(
        matches!(error, ReadError { line: 3, problem: Problem::IdNotTheHeader { header, stated }, .. } if header == model && stated == title)
    );
}

#[test]
fn a_name_that_no_entity_or_several_answer_to_or_of_a_file_not_read_is_refused_naming_the_line() {
    let error = refused(&sample::TEXT.replacen("$title", "$subject", 1));
    assert!(matches!(&error, ReadError { line: 20, problem: Problem::UnknownName(name), .. } if name == "$subject"), "{error}");

    let another = "\n[AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA]\nnonce: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA, timestamp: 1970-01-01T00:00:00.000Z\nlww: { name: \"title\" }\n";
    let error = refused(&format!("{}{another}", sample::TEXT));
    assert!(
        matches!(&error, ReadError { line: 20, problem: Problem::AmbiguousName { name, entities: 2 }, .. } if name == "$title"),
        "{error}"
    );

    let error = refused(&sample::TEXT.replacen("$title", "title@missing.evpack", 1));
    let missing = Path::new("cognition/missing.evpack");
    assert!(matches!(&error, ReadError { line: 20, problem: Problem::UnknownFile(path), .. } if path == missing), "{error}");
}

/// The source of a timestamp's error or of a value's is the reader's, so that a caller can
/// downcast it.
#[test]
fn a_problem_that_wraps_an_error_gives_it_as_its_source() {
    use ankurah_core_types::DecodeError;
    use std::error::Error;
    let error = refused(&sample::TEXT.replacen("23.846Z", "23.85Z", 1));
    assert!(matches!(error.source().and_then(|source| source.downcast_ref::<TimestampError>()), Some(TimestampError::Form)), "{error}");
    let short = "A".repeat(42);
    let error = refused(&sample::TEXT.replacen("\"Intention\"", &short, 1));
    assert!(matches!(&error.problem, Problem::Value { word, .. } if *word == short), "{error}");
    assert_eq!(error.line, 3);
    assert!(matches!(error.source().and_then(|source| source.downcast_ref::<DecodeError>()), Some(DecodeError::InvalidLength)), "{error}");
}
