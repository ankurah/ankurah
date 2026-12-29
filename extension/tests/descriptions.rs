use ankurah_extensions::*;
use std::collections::BTreeMap;

fn id(v: u8) -> EntityId { EntityId::from_bytes([v; 32]) }
fn example() -> Description {
    let verb = Verb { id: id(3), arguments: Contract::opaque(id(4)), returns: Contract::opaque(id(5)) };
    Description::new(id(1), vec![ExtensionType { id: id(2), verbs: vec![verb] }])
}

#[test]
fn relay_future_description_and_mandatory_capabilities() -> Result<()> {
    let mut description = example();
    description.requires.push(id(8));
    assert!(matches!(description.validate(&[]), Err(Error::Unsupported)));
    description.validate(&[id(8)])?;
    #[cfg(feature = "stream")]
    {
        let doc = description.document(&ankurah_stream::SigningKey::from_bytes(&[3; 32]))?;
        assert!(matches!(doc.understand(&[]), Err(Error::Unsupported)));
        assert_eq!(doc.understand(&[id(8)])?, description);
        assert!(Document::read(&vec![0; MAX_DESCRIPTION + 1]).is_err());
    }
    Ok(())
}

#[test]
fn same_shapes_cannot_substitute_for_a_verb_or_a_type() -> Result<()> {
    let d = example();
    let verb = d.types[0].verbs[0].clone();
    assert_eq!(d.negotiate(id(2), &verb)?, verb);
    assert!(d.negotiate(id(7), &verb).is_err());
    assert!(d.negotiate(id(2), &Verb { id: id(7), ..verb.clone() }).is_err());
    let mut duplicate = d.clone();
    duplicate.types[0].verbs.push(verb);
    assert!(duplicate.validate(&[]).is_err());
    let mut more = d.clone();
    more.types.push(ExtensionType { id: id(7), verbs: vec![Verb { id: id(9), ..d.types[0].verbs[0].clone() }] });
    more.validate(&[])?;
    #[cfg(feature = "stream")]
    assert_eq!(more.document(&ankurah_stream::SigningKey::from_bytes(&[4; 32]))?.understand(&[])?, more);
    Ok(())
}

#[test]
fn only_shared_optional_siblings_cross_a_negotiated_boundary() -> Result<()> {
    let mut d = example();
    let member = Membership { optional: false, properties: BTreeMap::new() };
    let old = Payload::Components(BTreeMap::from([(id(6), member.clone())]));
    d.types[0].verbs[0].returns.payload = old;
    let known = d.types[0].verbs[0].clone();
    let mut extended = known.clone();
    let Payload::Components(ref mut m) = extended.returns.payload else { unreachable!() };
    m.insert(id(8), Membership { optional: true, ..member.clone() });
    assert_eq!(d.negotiate(id(2), &extended)?, known);
    d.types[0].verbs[0] = extended.clone();
    assert_eq!(d.negotiate(id(2), &known)?, known);
    assert_eq!(d.negotiate(id(2), &extended)?, extended);
    let Payload::Components(ref mut m) = d.types[0].verbs[0].returns.payload else { unreachable!() };
    m.insert(id(8), member);
    assert!(d.negotiate(id(2), &known).is_err());
    Ok(())
}
