//! Three creation events, of a model, of its `title` property and of the link that gives the
//! model the property, as the writer lays them out and as the geneses they state, for the
//! tests of reading and writing.

use std::collections::BTreeMap;

use ankurah_core_types::{ComponentId, EntityId, PropertyId, SystemComponent, SystemProperty, Value};

use super::{BackendOperations, Genesis, Operations, LWW};

pub const TEXT: &str = r#"[4wD7ltjWKHEZOXi6hJsj8Y23mA30B05pyZwDv-pdz-o]
nonce: I-QnwMppDz-TldUGtuitFV23BYGElMoId6A_2Xdqs2s, timestamp: 2026-11-16T02:14:23.846Z
lww: { label: "cognition.intention", name: "Intention" }, member: system:model

[Xsho71dAn-no25uZ11_--yihFG69mgyXoHsyxyKjOCA]
nonce: 9A4Pp2oT0O6ta-C2h3YWmfnX0KP5ZXTU9F8neXdS5fE, timestamp: 2026-11-16T02:14:23.846Z
lww: {
    name: "title"
    backend: "lww"
    value_type: "string"
    minted_for: $cognition.intention
    target_model: none
}
member: system:property

[6_3WOJtJpzK4JtwnE1nZbjjGHsg4ujcYFT2I0mqgtx8]
nonce: gOYRvkWA5GYFz6xHvhJ8hw9kZEbkD0OGDCWXXgUkN1s, timestamp: 2026-11-16T02:14:23.846Z
lww: {
    model: $cognition.intention
    property: $title
    optional: false
}
member: system:model-property
"#;

/// Each event's id, in the order of the text.
pub fn ids() -> [EntityId; 3] {
    [
        "4wD7ltjWKHEZOXi6hJsj8Y23mA30B05pyZwDv-pdz-o",
        "Xsho71dAn-no25uZ11_--yihFG69mgyXoHsyxyKjOCA",
        "6_3WOJtJpzK4JtwnE1nZbjjGHsg4ujcYFT2I0mqgtx8",
    ]
    .map(|id| EntityId::from_base64(id).unwrap())
}

pub fn geneses() -> Vec<Genesis> {
    let [model, title, link] = ids();
    let genesis = |entity, nonce: &str, values: Vec<(SystemProperty, Option<Value>)>, member| Genesis {
        entity,
        nonce: EntityId::from_base64(nonce).unwrap().to_bytes(),
        timestamp: 1_794_795_263_846,
        operations: Operations {
            backends: BTreeMap::from([(
                LWW.to_owned(),
                BackendOperations::Values(values.into_iter().map(|(property, value)| (PropertyId::System(property), value)).collect()),
            )]),
            memberships: vec![ComponentId::System(member)],
        },
    };
    let text = |text: &str| Some(Value::String(text.to_owned()));
    vec![
        genesis(
            model,
            "I-QnwMppDz-TldUGtuitFV23BYGElMoId6A_2Xdqs2s",
            vec![(SystemProperty::Label, text("cognition.intention")), (SystemProperty::Name, text("Intention"))],
            SystemComponent::Model,
        ),
        genesis(
            title,
            "9A4Pp2oT0O6ta-C2h3YWmfnX0KP5ZXTU9F8neXdS5fE",
            vec![
                (SystemProperty::Name, text("title")),
                (SystemProperty::Backend, text("lww")),
                (SystemProperty::ValueType, text("string")),
                (SystemProperty::MintedFor, Some(Value::Ref(model))),
                (SystemProperty::TargetModel, None),
            ],
            SystemComponent::Property,
        ),
        genesis(
            link,
            "gOYRvkWA5GYFz6xHvhJ8hw9kZEbkD0OGDCWXXgUkN1s",
            vec![
                (SystemProperty::Model, Some(Value::Ref(model))),
                (SystemProperty::Property, Some(Value::Ref(title))),
                (SystemProperty::Optional, Some(Value::Bool(false))),
            ],
            SystemComponent::ModelProperty,
        ),
    ]
}
