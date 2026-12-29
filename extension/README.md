# ankurah-extensions

Experimental Rust proof of concept for a shared extension description system. A host can inspect a description as data, choose a compatible implementation, and call it using the same component identities that a guest compiled against. The text formatter in this directory is a test fixture. Each application owns the actual verbs, effects, input sets and results it accepts.

The [Rust SDK](sdk) proposes typed extension points for entity presentation, peering and peer-specific policy. Its [examples](sdk/examples) are independent guest implementations. Each builds as a core Wasm module and can run natively.

The [JWT integration](../extensions/jwt-auth/EXTENSION.md) exercises a real node policy agent with both synchronous and asynchronous operations. Run `bash extensions/jwt-auth/check-extension.sh demo` for a native server and a Wasm replica that receives live policy changes.

## Run the experiment

From the workspace root, with nightly Rust, the `wasm32-unknown-unknown` target and a native machine supported by Wasmtime, run

```sh
bash extension/check.sh
bash extension/sdk/check.sh
```

The second script builds all three SDK guests, verifies their exports against [WIT](wit/extension.wit), and runs the same cases against native and signed Wasm providers. The first script runs the description tests with no optional features, builds the independent Rust guest, then runs the optimized suite including the engine test. It uses this workspace’s target configuration for entropy. A regular `cargo test -p ankurah-extensions --all-features` skips the test that requires a separately built Wasm file. No network service, database, browser, publisher credentials or ecosystem registry is needed.

The [integration test](tests/wasm.rs) is an executable example. It packages an actual Wasm build using signed Ankurah Stream, verifies the expected publisher and final signature, compiles the module, selects the same named extension as a native implementation, and compares exact replies. It also exercises a second configuration and nested calls from a guest to both providers. Timings include signed request creation, host input validation, handler decode and encode, host output validation and caller decoding. Cold engine startup is separate. The release test prints samples without asserting timing on a particular machine.

## Layering

| Cargo features | Code | Purpose |
| --- | --- | --- |
| None | [description](src/description.rs) | Portable descriptions, capability checks and contract matching with no node, engine or Stream runtime |
| `stream` | [wire](src/wire.rs), [package](src/package.rs), [guest](src/guest.rs) | Bounded in-memory messages, signed releases and a Rust guest export macro |
| `host` | [host](src/host.rs) | Install native providers, bind individual operations, grant and revoke calls, and route continuations |
| `wasmtime` | [engine](src/engine.rs) | Optional native Wasmtime adapter, compiled once per installation with a separate store per binding |

The sibling crate has no dependency on `ankurah-core` or the `ankurah` facade. The component derives use explicit Stream paths. This leaves open a facade re-export and keeps node lifecycle hooks, renderers and browser glue in adapters. Wasmtime is an optional feature for ease of experimentation. Moving that adapter to a sibling package would be reasonable if its lockfile or platform costs warrant it. The location of shared production mints remains open between Core and Commons.

## Identity and negotiation

```text
named extension instance
    └── implements type(s)
         └── verb(s)
              ├── argument contract → opaque bytes or a set of component descriptions
              └── return contract   → opaque bytes or a set of component descriptions

verified release → local installation → scoped binding of one verb → authorized slot
```

A [Document](src/document.rs) retains the signed Ankurah Stream bytes, including future versions and unknown metadata. Its ordered records are [minted components](mints/description). The entry identifies the instance and format version. Required capabilities precede the types. Each type carries its verbs, each verb has two shapes in argument and result order, and each component in a shape has its property declarations. Unknown optional records are skipped for local interpretation. Unknown mandatory records prevent activation. Relay the original release bytes to preserve the publisher signature. Version 1 uses full EntityIds for the instance, types, verbs, contracts, component memberships and properties. For one-component payloads the component ID can also be the contract ID. A composite or opaque contract needs its own agreed ID. The registry checks the requested type, verb, input and output, optional named instance and exact Wasm pin. The pin includes the publisher, signed transcript and module digest.

The source of the expected verb must be trusted by the host. A description is a claim. The host decides what it actually understands. Put new mandatory semantics in a new identity or the required capability list. The common projection keeps only optional sibling components declared by both participants. The sender produces that projection. Sending extra fields or components is an error. Matching includes field backend, type and optionality. Reference semantics, effects and application-specific value checks still belong to the implementing endpoints.

The [fixture mints](mints) are local experiments. The formatting type and verb use independent creation events. The test reads their existing IDs from trusted fixture headers. The named provider and Stream components have their own creation events. The build derives the typed [guest](examples/uppercase.rs) directly from the input and output mints. No downloaded catalog events are imported into a live node.

## Dispatch and revocation

1. Inspect a description or pass an intact package onward. For local execution, choose a trusted publisher, verify the release and check its purpose before installing. An installed native function is trusted host code.
2. Bind a host-known verb to a chosen installation, local scope and configuration. A scope should distinguish the peer, principal and data permissions relevant to access. Binding can instantiate code, including a Wasm start function. Approve activation first.
3. Grant a numbered slot from the host or one concrete binding to another binding. A guest names a slot, never the caller or destination identity. Cross-scope delegation is refused. Native slots can expose narrow host services. A grant covers the full negotiated input and output. The embedding application must project only permitted data.
4. Invoke with an expected binding and deadline. A guest may yield a request with continuation bytes. The registry releases the handler lock, checks the child grant and contracts, then resumes the original handler with the validated reply. Nested requests share one deadline and a budget of eight active bindings and 32 handler steps. Recursion is rejected.
5. Revoking a slot invalidates pending replies, including revoke-and-regrant and changes during nested calls. Unbinding removes associated slots and retires the store once outstanding references drop. Rebind with fresh grants when permissions, user, configuration or release change. Clear external caches separately. Native code already running cannot be interrupted or rolled back.

## Experimental wire choices

- The signed package starts with a minted manifest containing the description bytes, ABI, module digest, length and chunk count. Each later anonymous entry has a chunk index and binary data. The in-memory profile caps code at 32 MiB, chunks at 256 KiB and descriptions at 128 KiB. Verification checks the expected final signer, frame layout, order, length and digest before returning the module. The engine checks Wasm syntax and imports separately.
- A typed call uses one signed Stream with one anonymous entry point and at most 32 components and 256 properties. The byte limit is 1 MiB per input, result, configuration or continuation. Opaque contracts pass bytes through by explicit agreement. A Stream signature alone never grants invocation rights. The fixture keys are public test constants.
- The provisional ABI exports memory, `reserve(u32) -> u32` and `invoke() -> u64`. The returned word holds length in the upper 32 bits and offset in the lower 32 bits. Framing is defined in [guest.rs](src/guest.rs). Inputs and outputs are copied. This tests a synchronous call over complete buffers.
- The Wasmtime adapter allows one memory up to 32 MiB, two bounded tables, 80 million fuel units per step and eight bounded entropy requests per step. The existing wasm32 random backend needs a wasm-bindgen entropy import for Stream reference scopes. Other recognized metadata imports trap if used. No WASI or node handle is supplied. This narrow adapter follows the locked toolchain and requires retesting if its import names or signatures change.

## Limits of the experiment

The registry is in memory. Host policy, download discovery, durable configuration, protected data selection, asynchronous cancellation, isolation across untrusted tenants and browser integration require application work. The deadline is checked at call boundaries, with per-step Wasm fuel as a separate bound. A busy binding can refuse a concurrent step. The test handles an individual authorized Stream snapshot. General graph projection, incremental streams and zero-copy are outside this profile. The example defines no production Manifold, peer-admission or policy contract. The local measurements are a feasibility result for a small message.

## Asynchronous work

A regular call runs to completion under a shared deadline. For a background operation use [Registry::invoke_task](src/host/task.rs) with host-provided services, a call limit and an outer cancellation or timeout policy. The guest implements an ordinary async function.

```rust,ignore
async fn summarize(mut context: ExtensionContext, question: Vec<u8>) -> Result<Vec<u8>> {
    let rows = context.call(FETCH, question).await?;
    context.call(SUMMARIZE, rows).await
}
```

The [task adapter](src/task.rs) keeps the future pinned in a private instance. Each context call yields a slot and a request on the existing buffer ABI. The embedding host owns the service table and decides which slots to expose for this particular invocation. It keeps credentials, live queries, listeners, transaction guards and timers local. Use `context.request` for minted Stream components. Releasing the grant, unbinding, or dropping the host future cancels a pending wait and drops the isolated instance. Independently spawned host work needs its own cancellation guard.

This prototype supports one outstanding context operation per task. Separate tasks can progress concurrently. An arbitrary future that suspends without a host request cannot make progress in this adapter. No native pointer or authority is serialized into a ticket. [Tests](tests/tasks.rs) cover the ordinary await path, bounded work, cancellation and regrant.
