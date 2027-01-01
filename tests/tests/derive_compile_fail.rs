//! Compile-fail coverage for `#[derive(Component)]` schema validation.

#[test]
fn derive_model_rejections() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/reserved_collection_prefix.rs");
    t.compile_fail("tests/compile_fail/component_id.rs");
    t.compile_fail("tests/compile_fail/default_mint_missing.rs");
    t.compile_fail("tests/compile_fail/duplicate_normalized_property.rs");
}

/// A struct that names a mint, `#[component(mint = "...")]`, compiles only when the file is there
/// and agrees with it.
#[test]
fn a_struct_that_disagrees_with_its_mint_is_refused() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/mint_missing_file.rs");
    t.compile_fail("tests/compile_fail/mint_beside_label.rs");
    t.compile_fail("tests/compile_fail/mint_beside_property_id.rs");
    t.compile_fail("tests/compile_fail/mint_without_the_property.rs");
    t.compile_fail("tests/compile_fail/mint_with_an_undeclared_property.rs");
    t.compile_fail("tests/compile_fail/mint_other_optionality.rs");
    t.compile_fail("tests/compile_fail/mint_value_type.rs");
    t.compile_fail("tests/compile_fail/mint_backend.rs");
    t.compile_fail("tests/compile_fail/mint_edited_by_hand.rs");
}
