#![cfg(all(feature = "wasmtime", not(target_arch = "wasm32")))]
mod support;
use ankurah_extensions::{host::*, package, Error, Result};
use ankurah_stream::SigningKey;
use std::time::Instant;
use support::*;

#[test]
#[ignore = "run extension/check.sh to build the independent guest first"]
fn native_and_wasm() -> Result<()> {
    let module = std::fs::read(std::env::var("EXTENSION_GUEST").expect("use extension/check.sh")).unwrap();
    let key = SigningKey::from_bytes(&[7; 32]);
    let document = description().document(&key)?;
    let artifact = package::pack(&document, &module, &key)?;
    let verified = package::verify(&artifact, &key.verifying_key())?;
    assert_eq!(verified.code(), module);
    let registry = Registry::default();
    let native = registry.install_native(description(), uppercase::handle)?;
    let start = Instant::now();
    let wasm = registry.install_wasm(&verified)?;
    let v = verb();
    let pinned = || Selection { pin: Some(verified.release()), ..selection(&v, 1, b"") };
    assert_eq!(registry.candidates(&pinned()), vec![wasm]);
    assert_eq!(registry.candidates(&selection(&v, 1, b"")), vec![native, wasm]);
    assert!(matches!(registry.bind(native, pinned()), Err(Error::Incompatible)));
    let guest = registry.bind(wasm, pinned())?;
    println!("Wasm {} bytes, signed package {} bytes, compile and first binding {:?}", module.len(), artifact.len(), start.elapsed());
    let local = registry.bind(native, selection(&v, 1, b""))?;
    let data = input("Laurel ß");
    assert!(matches!(registry.invoke(0, guest, &data, deadline()), Err(Error::Denied)));
    registry.grant(Caller::Host, 0, guest)?;
    registry.grant(Caller::Host, 1, local)?;
    let a = registry.invoke(0, guest, &data, deadline())?;
    let b = registry.invoke(1, local, &data, deadline())?;
    assert_eq!(a, b);
    assert_eq!(output(&a), "LAUREL SS");
    let other = registry.bind(wasm, selection(&v, 2, b"lower"))?;
    registry.grant(Caller::Host, 2, other)?;
    assert_eq!(output(&registry.invoke(2, other, &data, deadline())?), "laurel ß");
    // A second guest suspends, requests another binding and resumes with its result.
    let delegate = registry.bind(wasm, selection(&v, 1, b"delegate"))?;
    registry.grant(Caller::Host, 3, delegate)?;
    assert!(matches!(registry.invoke(3, delegate, &data, deadline()), Err(Error::Denied)));
    for child in [local, guest] {
        registry.grant(Caller::Extension(delegate), 1, child)?;
        assert_eq!(registry.invoke(3, delegate, &data, deadline())?, a);
    }
    if !cfg!(debug_assertions) {
        for (label, slot, binding) in [("native", 1, local), ("wasm", 0, guest)] {
            let mut us = Vec::new();
            for _ in 0..200 {
                let start = Instant::now();
                let answer = registry.invoke(slot, binding, &input("Laurel ß"), deadline())?;
                assert_eq!(output(&answer), "LAUREL SS");
                us.push(start.elapsed().as_micros());
            }
            us.sort_unstable();
            println!(
                "{label} 200 warm calls including signed encode, checks, handler and decode: p50={}us p95={}us p99={}us",
                us[99], us[189], us[197]
            );
        }
    }
    registry.uninstall(wasm);
    assert!(matches!(registry.invoke(0, guest, &data, deadline()), Err(Error::Denied)));
    assert_eq!(registry.invoke(1, local, &data, deadline())?, a);
    Ok(())
}
