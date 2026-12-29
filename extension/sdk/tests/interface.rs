#![cfg(not(target_arch = "wasm32"))]
use std::collections::BTreeMap;
use wasmparser::{ExternalKind, FuncType, Parser, Payload, TypeRef, ValType};
use wit_parser::{Resolve, Type, WorldItem};

fn functions() -> BTreeMap<String, FuncType> {
    fn lower(t: Type) -> ValType {
        match t {
            Type::U32 => ValType::I32,
            Type::U64 => ValType::I64,
            _ => panic!("not a buffer ABI scalar"),
        }
    }
    let mut wit = Resolve::default();
    let package = wit.push_str("extension.wit", include_str!("../../wit/extension.wit")).unwrap();
    let world = wit.select_world(&[package], Some("guest")).unwrap();
    wit.worlds[world]
        .exports
        .values()
        .map(|item| {
            let WorldItem::Function(f) = item else { panic!("unexpected interface") };
            (f.name.clone(), FuncType::new(f.params.iter().map(|p| lower(p.ty)), f.result.map(lower)))
        })
        .collect()
}

#[test]
fn parses_shared_wit() {
    let exports = functions();
    assert_eq!(exports.len(), 2);
    assert_eq!(exports["reserve"], FuncType::new([ValType::I32], [ValType::I32]));
    assert_eq!(exports["invoke"], FuncType::new([], [ValType::I64]));
}

#[test]
#[ignore = "run extension/sdk/check.sh to build the three guests"]
fn compiled_exports_agree_with_wit() {
    let path = std::path::PathBuf::from(std::env::var_os("SDK_GUESTS").unwrap());
    for name in ["album", "app_managed_node", "workspace_policy"] {
        let bytes = std::fs::read(path.join(format!("{name}.wasm"))).unwrap();
        let mut expected = functions();
        let mut types = vec![];
        let mut indices = vec![];
        let mut memory = false;
        for payload in Parser::new(0).parse_all(&bytes) {
            match payload.unwrap() {
                Payload::TypeSection(items) => types.extend(items.into_iter_err_on_gc_types().map(Result::unwrap)),
                Payload::ImportSection(items) => {
                    for import in items.into_imports() {
                        if let TypeRef::Func(id) = import.unwrap().ty {
                            indices.push(id)
                        }
                    }
                }
                Payload::FunctionSection(items) => indices.extend(items.into_iter().map(Result::unwrap)),
                Payload::ExportSection(items) => {
                    for export in items {
                        let export = export.unwrap();
                        if export.name == "memory" {
                            memory = export.kind == ExternalKind::Memory;
                        }
                        if let Some(signature) = expected.remove(export.name) {
                            assert_eq!(export.kind, ExternalKind::Func);
                            assert_eq!(types[indices[export.index as usize] as usize], signature, "{name} {}", export.name);
                        }
                    }
                }
                _ => (),
            }
        }
        assert!(memory && expected.is_empty(), "{name} missing memory or exports {expected:?}");
    }
}
