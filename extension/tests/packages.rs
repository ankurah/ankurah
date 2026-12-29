#![cfg(feature = "stream")]
use ankurah_extensions::{package::*, Error};
use ankurah_stream::SigningKey;

#[test]
fn multi_part_transfer_checks_publisher_contents_and_termination() {
    let key = SigningKey::from_bytes(&[9; 32]);
    let who = key.verifying_key();
    let other = SigningKey::from_bytes(&[10; 32]).verifying_key();
    let doc = {
        use ankurah_extensions::{Contract, Description, EntityId, ExtensionType, Verb};
        let id = |value| EntityId::from_bytes([value; 32]);
        let verb = Verb { id: id(3), arguments: Contract::opaque(id(4)), returns: Contract::opaque(id(5)) };
        let mut d = Description::new(id(1), vec![ExtensionType { id: id(2), verbs: vec![verb] }]);
        d.requires.push(id(6));
        d.document(&key).unwrap()
    };
    let bytes = vec![32; 2 * CHUNK + 9];
    let mut package = pack(&doc, &bytes, &key).unwrap();
    let checked = verify(&package, &who).unwrap();
    assert_eq!(checked.code(), bytes);
    assert_eq!(checked.document().bytes(), doc.bytes());
    assert!(matches!(checked.document().understand(&[]), Err(Error::Unsupported)));
    assert!(verify(&package, &other).is_err());
    assert!(verify(&package[..package.len() - 1], &who).is_err());
    package.push(0);
    assert!(verify(&package, &who).is_err());
    package.pop();
    package[CHUNK] ^= 1;
    assert!(verify(&package, &who).is_err());
    assert!(pack(&doc, &[], &key).is_err());
}

#[test]
fn call_frames_preserve_empty_continuations_and_reject_truncation() {
    use ankurah_extensions::{
        guest::{Request, Step},
        EntityId,
    };
    let request = Request {
        kind: EntityId::from_bytes([1; 32]),
        verb: EntityId::from_bytes([2; 32]),
        config: b"local",
        input: b"payload",
        resume: Some(&[]),
    };
    let data = request.encode().unwrap();
    assert!(Request::decode(&data[..65]).is_err());
    let decoded = Request::decode(&data).unwrap();
    assert_eq!(decoded.resume, Some(&[][..]));
    assert_eq!(decoded.config, b"local");
    assert_eq!(decoded.input, b"payload");
    let step = Step::Call { slot: 17, input: b"bytes".to_vec(), state: b"continue".to_vec() };
    assert_eq!(Step::decode(&step.encode().unwrap()).unwrap(), step);
    assert!(Step::decode(&[1, 2, 3]).is_err());
    assert!(Step::decode(&[255]).is_err());
}
