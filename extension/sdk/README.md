# Ankurah extension SDK

Use one Rust trait per extension type. The same implementation can be registered natively or compiled to a Wasm guest. Hosts can read the signed description, including presenter variants and property interests, without loading the code.

| Type and trait | Verb | Rust input → result | Working guest |
| --- | --- | --- | --- |
| [Entity presentation · Presenter](src/render.rs) | `present_batch` | `Batch → Reply` via `PresentBatch → PresentReply` | [Album](examples/album.rs) |
| Entity presentation | `present` | `RenderRequest → Presentation` | Single-appearance comparison |
| [Peering · PeerHooks](src/peering.rs) | `provide_presence` | `PresenceRequest → PresenceData` | [App-managed node](examples/app_managed_node.rs) |
| Peering | `before_registration` | `PeerObservation → PeerAssessment` | Same guest |
| [Policy · Policy](src/policy.rs) | `predict_edit` | `EditProposal → EditForecast` | [Workspace policy](examples/workspace_policy.rs) |
| Policy | `predict_replication` | `ReplicationCandidate → ReplicationForecast` | Same guest |

## Try it

From the workspace root run `bash extension/sdk/check.sh`. It builds the three Rust guests for `wasm32-unknown-unknown`, parses the shared WIT, checks the exported function types of each binary, and runs the same inputs through native and signed Wasm installations using Wasmtime. See [the host](tests/families.rs) for complete setup and assertions. For a fast native edit cycle run `cargo test --locked -p ankurah-extension-sdk --features host`.

## Combine async work and immediate decisions

The [JWT agent](../../extensions/jwt-auth/EXTENSION.md) uses a mixed interface. The [guest declaration](../../extensions/jwt-auth/src/extension/guest.rs) is the single list of supported operations. The `guest_interface!` macro generates the `Operation` implementations, the signed description's type and verb table, and dispatch for native instances and Wasm. A synchronous method receives its typed argument and the immutable binding bytes. An async function receives an `ExtensionContext` and its typed argument.

- Use [Service](src/tasks.rs) to share one request and reply type across a host callback and a guest await. The slot is local to that invocation.
- Use [Granted::call_with](src/host.rs) when success requires one specific host operation. The callback returns a guest reply and a host-only result. For example, a guest awaits readiness while the node retains the actual live query. Original host errors remain typed.
- Use `Granted::call_async` for several successive awaits with an explicit service table and a call budget. The host owns timeouts and cancellation. External guest timers and arbitrary wakeups require another service.

Run `bash extensions/jwt-auth/check-extension.sh demo` for the two-node example. Run the script without arguments for the original JWT integration cases using both providers.

## Write a guest

1. Use the [SDK manifest](Cargo.toml) for the relative path dependencies. Guest code needs `ankurah-extension-sdk` and the `ankurah` facade with `default-features = false` and features `derive` and `stream`. Build as a `cdylib`. Leave the SDK's host and runtime-tests features off.
2. Pick the trait. Reuse the [type, verb and payload mints](mints). Mint a fresh named provider for a new implementation. For example, from this directory, run `evpack mint --label org.example.my-presence --name MyPresence --out mints/examples/my-presence.evpack` once with a local evpack CLI. Keep the resulting file. The derive checks the mint relative to the Rust source. Repeating the mint creates a different identity.
3. Implement the typed methods and call `export!` once at module scope. Here is a guest that withholds presence and has no objection to registration.

```rust,ignore
use ankurah::Component;
use ankurah_extension_sdk::{self as sdk, peering::*, ExtensionResult};

#[derive(Debug, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/my-presence.evpack")]
pub struct MyPresence {}

impl PeerHooks for MyPresence {
    fn provide_presence(&mut self, _: &PresenceRequest, _: &()) -> ExtensionResult<PresenceData> {
        Ok(PresenceData { payload: None })
    }

    fn before_registration(&mut self, _: &PeerObservation, _: &()) -> ExtensionResult<PeerAssessment> {
        Ok(PeerAssessment { refusal: None, proposed_seed: None })
    }
}

sdk::export!(peering, MyPresence, MyPresence {});
```

The macro creates `description()`, `handle(request)` and the two Wasm exports. The implementation expression constructs a fresh guest for each invocation. Persist state in the host or provide a custom native closure around `dispatch` if a binding needs state. The codec key in the convenience macro is a public fixture. Never give a guest the publisher's private key.

## Bind a host

Enable `host` on the SDK and use the runtime through `ankurah_extension_sdk::runtime`. With a trusted native guest and an existing registry, host-selected scope, codec key and deadline, the call looks like this.

```rust,ignore
let description = guest::description()?;
let target = Target {
    instance: description.instance,
    scope,
    pin: None,
    installation: registry.install_native(description, guest::handle)?,
};
let client = peering::Client::bind(&registry, &target, &key, &())?;
let presence = client.provide_presence.grant(7)?;
let data = presence.call(PresenceRequest { local: None }, deadline)?;
```

For a Wasm installation enable `wasmtime` on the runtime. The publisher runs `description.document(&publisher_key)` and `package::pack`. The receiver runs `package::verify` with its expected key, checks the returned document against local policy, calls `install_wasm`, and can pin `verified.release()`. The SDK's client calls stay the same. A release pin excludes a native substitute. Keep the entire signed package for relay.

A client binds all its methods. To bind one, use `Endpoint::<PresenceRequest>::bind`. A host grant replaces the previous use of that slot. Revocation is explicit via `registry.revoke(Caller::Host, slot)`. Dropping an endpoint removes its binding and grants. Dropping a temporary call handle leaves the grant in place. The policy and projection decisions preceding a grant belong to the host.

## What is generated

- The facade's `Component` derive generates the statically typed Stream views and binds them to the proposed event packs. Marker components carry the type, method and named provider identities. Each single-component envelope also names its argument or return contract.
- The SDK's [extension_type! declaration](src/lib.rs) generates the Rust trait, per-method association of input with output, negotiation description, guest dispatch and host client. It is internal to the SDK for now. Adding a family here requires one module with mints and a method list. Implementing an existing family requires only a provider, its own mint and the export macro.
- [One WIT world](../wit/extension.wit) defines the two scalar functions on the current core Wasm adapter. It also documents the logical request and step records. The [ABI test](tests/interface.rs) checks real exports against WIT. The macro supplies the memory adapter. These binaries use exported linear memory and the documented frame format. They are core Wasm modules, so a Component Model runtime would need a lifting adapter.
- This gives each Rust provider named methods while the engine stays independent of the families. Per-family WIT could give other languages typed bindings. Generate such interfaces from the same definitions if a second language needs them. Maintaining duplicate WIT field schemas by hand risks drift in property identities, optionality and semantics.

## Type-specific boundaries

**Presentation.** Prefer the [batch API](src/render/batch.rs). Send one projection per entity, then one numbered request per appearance. Use independent label and variant fields. Answers can arrive in any order. A guest may decline one request. Missing data distinguishes `not-a-member`, `not-held-here` and `not-permitted`. Only disclose an absence reason when permitted. Media slots name host-whitelisted component and property pairs for that entity. Check access again before resolving media. Cache per appearance, release, variant, locale, grants and data revision. Reuse the result during paint.

The batch uses a minted envelope containing a bounded Stream of typed records. A projection can itself be a Stream understood only by the guest. The [declaration](src/render/declaration.rs) is signed discovery metadata. Every interest names one component and property. The host selects the allowed intersection. The current subset supports names, secondary text, a media property, words and rules. Only an unknown optional case on a well-formed row may be skipped. The prototype bounds batches at 64 requests, positions at 16 per card, individual text at 400 characters and known card text at 8 KiB. These limits do not guarantee latency. The original singleton call remains for measuring overhead.

**Peering.** A host can supply an attestation for forwarding. Only the original bytes or no data are allowed. The node checks trust and verifies a seed before creating an observation. An adoption proposal is valid only for the verified seed with no existing local seed. The node must recheck and adopt after registration succeeds. No node handle, reset instruction or persistence authority crosses the boundary.

**Policy.** Bind each peer and configuration revision separately. The guest receives only permitted change and evidence snapshots. A forecast can be yes, no or unknown. The host owns the advisory or required choice and any override policy. `decide` is one conservative local composition. A caller should map unavailable or stale evidence to unknown. A replication forecast describes interest in one candidate. It grants no read access and creates no subscription. The remote node still makes the final admission decision.

These are provisional SDKs, examples and mints. They exercise the runtime in isolation. They do not install hooks into a live node or change a UI.
