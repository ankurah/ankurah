# JwtAgent as a native or Wasm extension

The experiment keeps the existing `JwtAgent` surface and moves the policy evaluator behind eight minted verbs. The same Rust [guest](src/extension/guest.rs) runs natively and in Wasmtime. An app chooses one trusted provider before starting a node. The node retains its keys, sessions, weak database context, subscriptions, transactions and scheduling.

## Try the two-node demo

From the workspace root with nightly Rust and the `wasm32-unknown-unknown` target installed, run

```sh
bash extensions/jwt-auth/check-extension.sh demo
```

[The demo](examples/portable_jwt.rs) builds a real module, signs an Ankurah Stream package, verifies it, and starts a native durable node and a Wasm-backed replica with temporary Sled databases. The editor creates and reads a post. The reader gets a write denial. Replacing the server's policy revokes the editor's permission on the running replica. The demo uses disposable public test fixtures. Its signing key is unsuitable for any other purpose.

## Choose an implementation

| Feature on `ankurah-jwt-auth` | Effect |
| --- | --- |
| Default | The original local implementation |
| `extension` | Existing constructors select the compiled-in guest through the registry |
| `extension-wasmtime` | Adds an explicit choice of installed Wasm provider on native hosts |
| `extension-guest` | Builds the portable guest entry points on wasm32 |

A native app built with `extension-wasmtime` can take a signed release from its own distribution channel. Verify it against the publisher and exact release selected by local policy.

```rust
use ankurah::stream::VerifyingKey;
use ankurah_extensions::package::{self, Release};
use ankurah_jwt_auth::{extension::Provider, JwtAgent};

fn replica(bytes: &[u8], publisher: &VerifyingKey, approved: Release)
    -> anyhow::Result<JwtAgent>
{
    let package = package::verify(bytes, publisher)?;
    anyhow::ensure!(package.release() == approved, "unapproved JWT release");
    let provider = Provider::from_verified(&package)?;
    JwtAgent::new_ephemeral().with_extension(provider)
}
```

Use `JwtAgent::new_durable(keys, path)?.with_extension(provider)?` for a durable installation. Pass the result to the same node constructor as before. Select the provider before cloning or starting the agent. Cloning a provider shares compiled code. Each bound verb and independent guest task gets its own instance. `agent.extension_release()` identifies the chosen Wasm release, or returns `None` for native execution. Explicit selection and invocation failures propagate. The adapter never retries rejected work through a different provider.

## Author a guest

Start with [the interface declaration](src/extension/guest.rs). It connects the minted Rust components in [messages.rs](src/extension/messages.rs) to handlers. The SDK generates operation types, runtime descriptions, typed input and output checks and the entry point for both implementations. Each method has its own argument component. The named instance, type, verbs and Stream components have [provisional creation records](mints). Keep their identities when recompiling.

| Method | Guest responsibility | Host responsibility |
| --- | --- | --- |
| `Start` | Ask to watch the policy models and await readiness | Create nine live queries in a weak anonymous context, await durable answers and retain their guards |
| `Preflight` | Request a tracked read and decode its owned snapshot | Fetch the approved policy models asynchronously before checking an unbound model |
| `Authenticate` | Request verification, consume projected principals and accept or veto the verified set | Validate the original tokens with the active keys, enforce all-or-nothing verification and construct the exact contexts |
| `Compile` | Build an evaluator from stored bindings and mark incomplete graphs pending | Capture owned rows, validate the returned projection, match the verification key and publish one policy generation |
| `CanAccess` | Check whether any principal has the appropriate model privilege | Preserve local privileged access and policy bootstrap access |
| `ReadPredicate` | Build scoped resolved AnkQL predicates for scans or retrieval by identity | Apply the returned predicate to the local selection |
| `CheckWrite` | Evaluate memberships, old and new row scopes, claim substitutions and grants | Project scope fields and memberships, protect reserved data and apply the decision to the transaction |
| `RegisterSchema` | Evaluate proposed schema changes from classified facts | Read the catalog and plan, enforce the local minimum checks, serialize authoring through commit |

The adapter reuses [the original policy evaluator](src/bound_policy.rs), including pending bindings and claim typing. [The host](src/extension/host.rs) consumes the same signed Stream contracts as the Wasm guest. This binding profile is for a locally approved JWT evaluator. The SDK's [peer forecasting profile](../../extension/sdk/src/policy.rs) grants no authority over local edits.

### A capability in place of a node handle

The guest can write an ordinary asynchronous handler.

```rust
async fn start(mut ctx: ExtensionContext, _: StartRequest) -> ExtResult<Ready> {
    ctx.watch_policy().await
}
```

The [guest facade](src/extension/protocol.rs) exposes `ctx.watch_policy()`, `ctx.fetch_policy()` and `ctx.verify_principals()`. It shares a typed `Service<WatchPolicy, Ready>` with the host for the watch operation. The host closure returns a pair. Only the first item crosses into the guest. The host retains the second item, such as a subscription guard or the original verified contexts.

```rust
let (_, queries) = endpoint.grant(slot)?.call_with(
    StartRequest {}, WATCH, move |_| async move {
        let queries = Arc::new(PolicyQueries::new(&context)?);
        queries.wait_durable_answered().await?;
        Ok::<_, anyhow::Error>((Ready {}, queries))
    },
).await?;
```

[The SDK](../../extension/sdk/src/host.rs) rejects an omitted, repeated, mistyped or ungranted service call. A local fetch failure retains its original Rust error type. The host can match an offline replica's `NoDurablePeers` error without parsing a string. For several sequential services use `call_async` with an explicit service table and call budget. Only context-driven waits are supported inside the guest. Independent invocations can progress concurrently.

### Lifetime of the policy

1. The agent waits for the nine policy declarations in the local catalog. Opening these queries uses the policy bootstrap exemption. This prevents startup from depending on the policy it is loading.
2. The guest yields a service request. The host polls the actual database work, then resumes the guest on a later step. No registry or guest lock spans the await. Cancellation releases the pending instance and host-owned work.
3. The retained queries cover roles, privileges, grants, model policies, property bindings, scopes, resolved scopes, claim parameters and the verification key. The host [subscribes before the first refresh](src/agent_state.rs). A change triggers a new owned snapshot and a synchronous compilation call. A preflight fetch cannot publish a competing evaluator.
4. Refreshes serialize snapshot through publication. Each published policy owns fresh bindings. In-flight calls can finish on their original generation. The existing Core cache for a known-ID retrieval predicate is scoped to one operation and its session revision. This change does not reauthorize an operation already underway. Notifications run after the refresh lock is released. A missing restriction stays a denial, an incomplete graph can wait for subsequent updates, and execution failures clear the policy. Inspect `agent.state_handle()` for `extension_error`.
5. The last agent owner drops the synchronization handle. Pending work and query guards are released. The database context uses a weak node handle.

## Run the checks

```sh
# Original implementation
cargo test --locked -p ankurah-jwt-auth --tests --no-default-features

# Native extension, fast edit cycle
cargo test --locked -p ankurah-jwt-auth --features extension-conformance --test extension_conformance

# Build the guest, run the unit tests and replay the integration suites twice
bash extensions/jwt-auth/check-extension.sh

# Run a single case under both providers
bash extensions/jwt-auth/check-extension.sh test_ephemeral_receives_policy_via_livequery
```

[The conformance harness](tests/extension_conformance.rs) includes the original integration files unchanged. The explicit test-only feature `extension-conformance` keeps this harness out of ordinary builds. Its factory selects the signed module for the Wasm run. The production path uses explicit selection and never reads a test path from the environment. The workspace release profile uses LTO, so allow extra time on the first build.

For warm timings after the script has built the guest, run

```sh
JWT_EXTENSION_WASM="${CARGO_TARGET_DIR:-$PWD/target}/wasm32-unknown-unknown/release/ankurah_jwt_auth.wasm" \
JWT_TIMING=1 cargo test --locked --release -p ankurah-jwt-auth \
  --features extension-wasmtime,extension-conformance --test extension_conformance \
  warm_policy_calls -- --nocapture --test-threads=1
```

This samples 512 public API calls after 16 warmups for each provider and operation. The four-model fixture includes one scoped author. Timings include encoding, Stream validation and guest evaluation. They exclude compilation, initial binding, key generation, networking and database waits.

## Boundaries of this experiment

- A signed, matching release can still make an incorrect local policy decision. Grant authority only to an explicitly approved implementation. A hostile policy provider requires further work on the host's validation of returned predicates, plan complexity and data disclosure.
- The adapter retains JWT signature verification, bearer forwarding, key rotation, policy authoring and schema transactions. Local root never crosses the guest boundary. The guest sees projected claims, including string-valued custom claims. Other custom values remain unsupported in scopes. The existing policy file and JWT formats are unchanged.
- The outer messages are minted Ankurah Streams. Nested graph, predicate, principal and evaluator fields use size-limited, fixed-integer bincode with trailing bytes rejected. Those fields currently depend on the matching Rust type layouts. Treat each as a provisional wire profile and mint a new contract for incompatible changes.
- The ABI copies complete buffers. A single method or configuration is capped at 1 MiB. Bound rules are cached in the guest, but their encoded bytes still travel in each Wasm request. The integration uses the current nine-query snapshot semantics. It does not provide an atomic database revision across independent queries.
- Long-lived work is hosted by the node. This guest has no ambient database handle, timer, networking, arbitrary Rust executor or detached background thread. Changing policy is live. Replacing a running agent's executable, browser-hosted JWT execution, automatic peer distribution and composing several authoritative agents remain separate work.
