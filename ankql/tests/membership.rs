use ankql::ast::{ComponentId, EntityId, Predicate, Resolved, Selection, SystemComponent};

#[test]
fn membership_identities_round_trip() {
    for model in [
        ComponentId::EntityId(EntityId::from_bytes([0xff; 32])),
        ComponentId::System(SystemComponent::Model),
        ComponentId::System(SystemComponent::Property),
        ComponentId::System(SystemComponent::ModelProperty),
    ] {
        assert_eq!(model.to_string().parse::<ComponentId>().unwrap(), model);
        let selection: Selection<Resolved> = Predicate::MemberOf(model).into();
        let parsed = ankql::parser::parse_selection(&selection.to_string()).unwrap();
        assert_eq!(parsed.predicate, Predicate::MemberOf(model.into()));
        let bytes = bincode::serialize(&selection).unwrap();
        assert_eq!(bincode::deserialize::<Selection<Resolved>>(&bytes).unwrap(), selection);
    }
    assert_eq!(ComponentId::System(SystemComponent::Model).to_string(), "system:model");
    assert!("system:unknown".parse::<ComponentId>().is_err());
    for label in ["album", "artist's works"] {
        let selection = Selection::from(Predicate::<ankql::ast::Parsed>::MemberOf(label.into()));
        assert_eq!(ankql::parser::parse_selection(&selection.to_string()).unwrap(), selection);
    }
}

#[test]
fn membership_references_include_disjunction_and_negation() {
    let a = ComponentId::EntityId(EntityId::from_bytes([1; 32]));
    let b = ComponentId::EntityId(EntityId::from_bytes([2; 32]));
    let member = |model| Predicate::<Resolved>::MemberOf(model);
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
    assert_eq!(parsed.predicate, Predicate::Not(Box::new(Predicate::MemberOf("album".into()))));
}
