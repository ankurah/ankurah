#![cfg(feature = "host")]
mod support;
use ankurah_extensions::{guest::Step, host::*, *};
use std::{
    sync::{Arc, Barrier},
    time::Instant,
};
use support::*;

#[test]
fn install_bind_grant_and_remove_are_independent() -> Result<()> {
    let r = Registry::default();
    let id = r.install_native(description(), uppercase::handle)?;
    assert_eq!(r.installed()[0], (id, Source::Native, description()));
    let v = verb();
    assert!(matches!(r.bind(id, Selection { instance: Some(kind()), ..selection(&v, 1, b"") }), Err(Error::Incompatible)));
    let binding = r.bind(id, selection(&v, 1, b""))?;
    let other = r.bind(id, selection(&v, 2, b"lower"))?;
    let arg = input("Tea");
    assert!(matches!(r.invoke(10, binding, &arg, deadline()), Err(Error::Denied)));
    assert!(matches!(r.grant(Caller::Extension(binding), 1, other), Err(Error::Denied)));
    r.grant(Caller::Host, 10, binding)?;
    r.grant(Caller::Host, 11, other)?;
    assert_eq!(output(&r.invoke(10, binding, &arg, deadline())?), "TEA");
    assert_eq!(output(&r.invoke(11, other, &arg, deadline())?), "tea");
    assert!(matches!(r.invoke(10, binding, &arg, Instant::now()), Err(Error::Budget)));
    r.grant(Caller::Host, 10, other)?;
    assert!(matches!(r.invoke(10, binding, &arg, deadline()), Err(Error::Stale)));
    r.unbind(binding);
    assert!(matches!(r.grant(Caller::Host, 12, binding), Err(Error::Missing)));
    assert_eq!(output(&r.invoke(11, other, &arg, deadline())?), "tea");
    r.uninstall(id);
    assert!(r.installed().is_empty());
    assert!(matches!(r.invoke(11, other, &arg, deadline()), Err(Error::Denied)));
    Ok(())
}

#[test]
fn typed_input_and_output_are_both_enforced() -> Result<()> {
    let r = Registry::default();
    let v = verb();
    let id = r.install_native(description(), |req| Ok(Step::Return(req.input.to_vec())))?;
    let b = r.bind(id, selection(&v, 1, b""))?;
    r.grant(Caller::Host, 1, b)?;
    assert!(matches!(r.invoke(1, b, &input("hi"), deadline()), Err(Error::Message(_))));
    let mut bytes = input("hi");
    bytes.push(0);
    assert!(r.invoke(1, b, &bytes, deadline()).is_err());
    assert!(r.invoke(1, b, b"raw", deadline()).is_err());
    let mut changed = v.clone();
    let Payload::Components(ref mut components) = changed.arguments.payload else { unreachable!() };
    let field = components.values_mut().next().unwrap().properties.values_mut().next().unwrap();
    field.value_type = ValueType::I64;
    assert!(changed.arguments.check(&input("hi")).is_err());
    assert!(matches!(r.bind(id, selection(&changed, 1, b"")), Err(Error::Incompatible)));
    Ok(())
}

#[test]
fn nested_slots_require_grants_and_cycles_are_bounded() -> Result<()> {
    let r = Registry::default();
    let v = verb();
    let id = r.install_native(description(), uppercase::handle)?;
    let a = r.bind(id, selection(&v, 1, b"delegate"))?;
    let b = r.bind(id, selection(&v, 1, b"delegate"))?;
    let c = r.bind(id, selection(&v, 1, b""))?;
    let arg = input("a");
    r.grant(Caller::Host, 0, a)?;
    r.grant(Caller::Extension(a), 1, b)?;
    assert!(matches!(r.invoke(0, a, &arg, deadline()), Err(Error::Denied)));
    r.grant(Caller::Extension(b), 1, a)?;
    assert!(matches!(r.invoke(0, a, &arg, deadline()), Err(Error::Budget)));
    r.grant(Caller::Extension(b), 1, c)?;
    assert_eq!(output(&r.invoke(0, a, &arg, deadline())?), "A");
    assert!(matches!(r.invoke(1, c, &arg, deadline()), Err(Error::Denied)));
    Ok(())
}

#[test]
fn revocation_during_a_call_discards_its_reply_even_after_regrant() -> Result<()> {
    let r = Arc::new(Registry::default());
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (start, finish) = (entered.clone(), resume.clone());
    let id = r.install_native(description(), move |req| {
        start.wait();
        finish.wait();
        uppercase::handle(req)
    })?;
    let b = r.bind(id, selection(&verb(), 1, b""))?;
    r.grant(Caller::Host, 1, b)?;
    let task = r.clone();
    let job = std::thread::spawn(move || task.invoke(1, b, &input("late"), deadline()));
    entered.wait();
    r.revoke(Caller::Host, 1);
    r.grant(Caller::Host, 1, b)?;
    resume.wait();
    assert!(matches!(job.join().unwrap(), Err(Error::Stale)));
    Ok(())
}

#[test]
fn opaque_contract_has_an_explicit_limit() -> Result<()> {
    let r = Registry::default();
    let mut d = description();
    let v = &mut d.types[0].verbs[0];
    v.arguments = Contract::opaque(EntityId::from_bytes([32; 32]));
    v.returns = v.arguments.clone();
    let v = v.clone();
    let id = r.install_native(d, |req| Ok(Step::Return(req.input.to_vec())))?;
    let b = r.bind(id, selection(&v, 1, b""))?;
    r.grant(Caller::Host, 0, b)?;
    assert_eq!(r.invoke(0, b, b"opaque", deadline())?, b"opaque");
    assert!(matches!(r.invoke(0, b, &vec![0; wire::MAX_MESSAGE + 1], deadline()), Err(Error::Budget)));
    Ok(())
}

#[test]
fn changing_a_nested_destination_cannot_redirect_a_pending_request() -> Result<()> {
    let registry = Arc::new(Registry::default());
    let weak = Arc::downgrade(&registry);
    let child = registry.install_native(description(), uppercase::handle)?;
    let child = registry.bind(child, selection(&verb(), 1, b""))?;
    let sender = Arc::new(std::sync::OnceLock::new());
    let who = sender.clone();
    let outer = registry.install_native(description(), move |req| {
        weak.upgrade().unwrap().grant(Caller::Extension(*who.get().unwrap()), 1, child)?;
        Ok(Step::Call { slot: 1, input: req.input.to_vec(), state: vec![] })
    })?;
    let outer = registry.bind(outer, selection(&verb(), 1, b""))?;
    sender.set(outer).unwrap();
    registry.grant(Caller::Host, 0, outer)?;
    assert!(matches!(registry.invoke(0, outer, &input("hold"), deadline()), Err(Error::Stale)));
    Ok(())
}

#[test]
fn discover_by_type_or_named_instance_without_running_a_provider() -> Result<()> {
    let r = Registry::default();
    let first = r.install_native(description(), |_| panic!("discovery ran the handler"))?;
    let mut d = description();
    d.instance = EntityId::from_bytes([78; 32]);
    let second = r.install_native(d, |_| panic!("discovery ran the handler"))?;
    let v = verb();
    let mut choice = selection(&v, 1, b"");
    assert_eq!(r.candidates(&choice), vec![first]);
    choice.instance = None;
    assert_eq!(r.candidates(&choice), vec![first, second]);
    choice.kind = instance();
    assert!(r.candidates(&choice).is_empty());
    Ok(())
}
