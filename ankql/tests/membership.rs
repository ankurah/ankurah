use ankql::ast::{
    ComponentId, EntityId, Expr, Parsed, ParsedComponentRef, Predicate, Resolved, Selection, SystemComponent, ValueOrPlaceholder,
};
use ankql::error::SqlGenerationError;
use ankql::parser::parse_selection;
use ankql::selection::sql::generate_selection_sql;

#[test]
fn display_counts_predicate_and_membership_placeholders() {
    let predicate = parse_selection("? AND MEMBEROF(?)").unwrap().predicate;
    assert_eq!(predicate.to_string(), "? AND MEMBEROF(?)");
    assert!(generate_selection_sql(&predicate, Some(2)).is_ok());
    assert!(matches!(
        generate_selection_sql(&predicate, Some(1)),
        Err(SqlGenerationError::PlaceholderCountMismatch { expected: 1, found: 2 })
    ));
}

#[test]
fn membership_parameters_follow_the_same_order_as_values() {
    let predicate = parse_selection("status = ? AND NOT MEMBEROF(?) AND (MEMBEROF(?) OR active = ?)").unwrap().predicate;
    assert!(generate_selection_sql(&predicate, Some(4)).is_ok());
    let a = ComponentId::System(SystemComponent::Model);
    let b = ComponentId::EntityId(EntityId::from_bytes([1; 32]));
    let values: [Expr<Parsed>; 4] = ["open".into(), a.into(), (&b).into(), true.into()];
    let bound = predicate.populate(values).unwrap();
    let expanded = format!("status = 'open' AND NOT MEMBEROF('{a}') AND (MEMBEROF('{b}') OR active = TRUE)");
    assert_eq!(bound, parse_selection(&expanded).unwrap().predicate);
}

#[test]
fn membership_parameters_require_a_component_or_its_id() {
    let predicate = parse_selection("MEMBEROF(?)").unwrap().predicate;
    let id = ComponentId::System(SystemComponent::Model);
    assert!(predicate.clone().populate([id; 0]).is_err());
    assert!(predicate.clone().populate([id; 2]).is_err());
    assert!(predicate.clone().populate(["album"]).is_err());
    let label = Expr::Predicate(Predicate::member_of("album".into()));
    assert!(predicate.clone().populate([label]).is_err());
    assert!(predicate.clone().populate([Expr::Predicate(predicate)]).is_err());
    assert_eq!(parse_selection("MEMBEROF('?')").unwrap().predicate, Predicate::member_of("?".into()));
}

#[test]
fn membership_placeholders_survive_mapping_and_bind_to_resolved_ids() {
    let parsed = parse_selection("NOT MEMBEROF(?)").unwrap();
    let resolved: Selection<Resolved> = ankql::selection::map_references(&parsed, &|_| unreachable!(), &|_| unreachable!());
    let predicate = resolved.predicate;
    assert!(predicate.referenced_models().is_empty());
    assert_eq!(predicate.to_string(), "(NOT (MEMBEROF(?)))");
    assert!(predicate.clone().populate(["album"]).is_err());
    assert!(predicate.clone().populate([Expr::Predicate(Predicate::MemberOf(ValueOrPlaceholder::Placeholder))]).is_err());
    assert!(bincode::serialize(&predicate).is_err());

    let id = ComponentId::System(SystemComponent::Property);
    let bound = predicate.populate([id]).unwrap();
    assert!(generate_selection_sql(&bound, Some(0)).is_ok());
    assert_eq!(bound, Predicate::Not(Box::new(Predicate::member_of(id))));
    assert_eq!(bound.referenced_models(), [id].into());
}

#[test]
fn membership_declarations_are_identified_by_address() {
    use ankurah_core_types::{ComponentStructDescriptor, PerEpochOnceCell};

    const fn descriptor() -> ComponentStructDescriptor {
        ComponentStructDescriptor {
            label: "playable",
            name: "Playable",
            properties: &[],
            system: None,
            explicit_id: None,
            minted: None,
            build_id: [0; 16],
            must_understand: false,
            resolved: PerEpochOnceCell::per_epoch(),
        }
    }
    static A: ComponentStructDescriptor = descriptor();
    static B: ComponentStructDescriptor = descriptor();

    let a = Predicate::<Parsed>::member_of(ParsedComponentRef::Declaration(&A));
    let b = Predicate::<Parsed>::member_of(ParsedComponentRef::Declaration(&B));
    assert_eq!(a, a.clone());
    assert_ne!(a, b);
    let repeated = Predicate::And(Box::new(a.clone()), Box::new(a));
    assert_eq!(repeated.referenced_models().len(), 1);
    assert_eq!(Predicate::Or(Box::new(repeated), Box::new(b)).referenced_models().len(), 2);
}

#[test]
fn membership_identities_round_trip() {
    for model in [
        ComponentId::EntityId(EntityId::from_bytes([0xff; 32])),
        ComponentId::System(SystemComponent::Model),
        ComponentId::System(SystemComponent::Property),
        ComponentId::System(SystemComponent::ModelProperty),
    ] {
        assert_eq!(model.to_string().parse::<ComponentId>().unwrap(), model);
        let selection: Selection<Resolved> = Predicate::member_of(model).into();
        // The pre-wrapper representation was the MemberOf variant tag followed by the bare ID.
        let bytes = bincode::serialize(&(8u32, model)).unwrap();
        assert_eq!(bincode::serialize(&selection.predicate).unwrap(), bytes);
        assert_eq!(bincode::deserialize::<Predicate<Resolved>>(&bytes).unwrap(), selection.predicate);
        assert_eq!(serde_json::to_value(&selection.predicate).unwrap(), serde_json::json!({ "MemberOf": model }));
        let parsed = ankql::parser::parse_selection(&selection.to_string()).unwrap();
        assert_eq!(parsed.predicate, Predicate::member_of(ParsedComponentRef::Id(model)));
        let bytes = bincode::serialize(&selection).unwrap();
        assert_eq!(bincode::deserialize::<Selection<Resolved>>(&bytes).unwrap(), selection);
    }
    assert_eq!(ComponentId::System(SystemComponent::Model).to_string(), "system:model");
    assert!("system:unknown".parse::<ComponentId>().is_err());
    for label in ["album", "artist's works"] {
        let selection = Selection::from(Predicate::<ankql::ast::Parsed>::member_of(label.into()));
        assert_eq!(ankql::parser::parse_selection(&selection.to_string()).unwrap(), selection);
    }
}

#[test]
fn membership_references_include_disjunction_and_negation() {
    let a = ComponentId::EntityId(EntityId::from_bytes([1; 32]));
    let b = ComponentId::EntityId(EntityId::from_bytes([2; 32]));
    let member = |model| Predicate::<Resolved>::member_of(model);
    let both = Predicate::And(Box::new(member(a)), Box::new(member(b)));
    assert_eq!(both.referenced_models(), [a, b].into());
    assert_eq!(both.required_memberships(), [&a, &b]);
    let nested = Predicate::And(Box::new(member(a)), Box::new(Predicate::Or(Box::new(member(b)), Box::new(Predicate::False))));
    assert_eq!(nested.required_memberships(), [&a]);
    assert!(Predicate::Not(Box::new(member(a))).required_memberships().is_empty());
    assert_eq!(Predicate::Or(Box::new(both), Box::new(member(a))).referenced_models(), [a, b].into());
    assert_eq!(Predicate::Not(Box::new(member(a))).referenced_models(), [a].into());
}

#[test]
fn negated_membership_parses_without_extra_parentheses() {
    let parsed = ankql::parser::parse_selection("NOT MEMBEROF('album')").unwrap();
    assert_eq!(parsed.predicate, Predicate::Not(Box::new(Predicate::member_of("album".into()))));
}
