# Entity Lifecycle

> **0.10 preview.** This chapter describes the pending StorageEngine and entity
> changes. The type split below is not the released 0.9 implementation.

## Views, Mutables, and Entities

An entity is one replicated object with an identity, properties, and a set of
model memberships. A model struct describes a particular set of properties;
its generated View and Mutable expose those properties with typed accessors.
Two Views of different models can therefore read the same entity.

| Handle | Holds | Purpose |
|---|---|---|
| `AlbumView` (implements `View`) | `Entity` | Read an entity through Album's typed accessors. |
| `AlbumMut` (implements `Mutable`) | `LocalTrxEntity` | Edit Album's properties inside a transaction. |
| `Entity` | `Resident` or `Proxy` | Read properties and memberships without choosing a model struct. |

These types separate read access from the two ways of producing a change:
local property mutations and application of existing events.

<iframe src="figures/entity-handles.html" title="Entity handles and their permitted operations" style="width: 100%; height: 580px; border: 0;"></iframe>

[Open the diagram at full width](figures/entity-handles.html).

## The Type Boundaries

`Entity::Resident` holds an `Arc<EntityInner>`: the node's committed, in-memory
instance of that entity. Only `WeakEntitySet` can construct it. The set keeps a
weak reference, and `EntityInner` retains its registry. This enforces one live
resident entity per ID within that set, without keeping unused entities alive forever.

`Entity::Proxy` is a readable handle whose target can change. A View obtained
from a Mutable reads the transaction's working state through this proxy. When
the transaction finishes, the proxy follows its outcome. Ordinary Views fetched
from the context read the resident entity directly.

The two transaction types have different capabilities:

| Type | Creation | Editing | Accepts |
|---|---|---|---|
| `LocalTrxEntity` | Identity is established by minting genesis | Forks the resident entity | Property mutations, later minted into events |
| `RemoteTrxEntity` | Identity comes from received input | Forks the resident entity | Existing events and state snapshots |

Both contain a shared `TrxEntity`: stable identity, once-set upstream, current
base head, working state, retained events, system epoch, and view lifecycle.
The local wrapper additionally owns its authoring context, editing lifetime,
and memberships waiting to be minted. Both wrappers can expose readable proxies.
Each transaction owns its working state; the shared implementation does not
share mutable state between transactions.

This structure enforces three boundaries:

- A readable `Entity` exposes neither property mutation nor event application.
- A `LocalTrxEntity` exposes mutation; a `RemoteTrxEntity` exposes application.
  Callers cannot switch modes on one transaction entity.
- Pending creations stay outside `WeakEntitySet`. Obtaining an ID does not
  publish a resident entity. Storage must commit before a transaction publishes one.

Detached state used for query evaluation has a separate type,
`TemporaryEntity`. It does not masquerade as a registered resident entity.

## What a Transaction View Reads

While a transaction is open, `mutable.read()` creates a View backed by its
proxy. That View can survive the transaction and follow later updates to the resident entity.

| Outcome | View of an edited entity | View of a new entity |
|---|---|---|
| Transaction open | Reads the working fork, including local edits | Reads the pending creation |
| Commit succeeds | Follows the updated resident entity | Follows the newly published resident entity |
| Rollback or drop | Returns to the current resident entity | Property reads and `mutable.read()` fail with `TransactionClosed` |

For example, an existing resident entity has `points = 1`. A transaction changes it to
`2`, and a View obtained from that Mutable reads `2` while an ordinary View of
the resident entity still reads `1`. After commit both read the resident entity's value.
After rollback the transaction View returns to the resident entity's value, including any changes
committed by other transactions in the meantime.

The proxy changes its target; the transaction entity never changes its kind.
Mutable handles stop accepting writes when their transaction closes. A
rolled-back creation reports an empty head and no memberships.


## Creation

`Transaction::create()` builds a pending `LocalTrxEntity`, initializing its
membership and properties without assigning an ID or registering a resident entity.
The first identity request freezes the mutations so far into a genesis event;
that event determines the entity ID. An explicit `id()` call or construction of
a `Ref` can make that request. If nothing asks for the ID, commit preparation
generates a single genesis containing all mutations. Mutations after an early
ID demand become a later update event.

| Before commit | Generated events |
|---|---|
| Create, edit, commit without demanding an ID | One genesis containing the final values |
| Create, demand ID, edit, commit | The retained genesis plus an update for later mutations |
| Create, demand ID, commit without further edits | The retained genesis alone |

Editing a committed entity forks its [backends](property-backends.md#the-propertybackend-trait),
memberships, and head into a `LocalTrxEntity` retaining the resident entity. New creations have no
upstream entity to fork.

System roots use the same preparation and publication machinery without a
user transaction. They are registered only after their genesis and state persist.


## Local Transaction Commit

A `LocalTrxEntity` mints its own events and folds each into its working state
as it is minted, so the state a commit writes is the transaction entity's own:
nothing is replayed onto a fresh fork.

Five phases execute in order:

**1. Mint events.** `mint_event` drains pending property operations and membership
additions into one event. Its first call for an unassigned creation mints genesis;
later calls append updates. Identity demand uses this same operation, so there is
no separate genesis field. A mint with no further edits adds no update. Retries
retain the exact events already minted.

**2. Rebase and authorize.** Shared `TrxEntity::rebase` incorporates upstream
history and advances `base_head`. The working state represents that base plus
the retained events and their required history. `ContextPolicy` checks the
complete proposed entity write against the upstream, initially and after each
rebase. A write already included in the base needs no new admission. Rebase
performs one pass; storage conflicts drive retries.

**3. Persist.** Before opening each storage attempt, select notification events
absent from the current base. Persist all retained payloads and the prepared
state atomically, using `base_head` as the storage CAS expectation. When storage
refuses, all affected residents catch up to its observed states and the reactor
hears about them, including state already loaded by a silent read. A creation
may acquire its upstream here after another delivery stored it. Then the
transaction entities rebase and check policy again before retrying. A denial
cannot prevent another affected resident from catching up.

**4. Publish.** After storage accepts, a resident still at `base_head` takes an
independent copy of the prepared state. A resident beyond that base already
contains this successful write: residents only load locally committed states.
Publication therefore performs no history reads, event application, or policy
checks. A creation registers its prepared state or uses the resident already
registered by a reader. Shared commit redirects live proxies and records the
resident for future reads. The enclosing transaction notifies the reactor of
what storage gained, regardless of whether publication changed the resident.
Snapshot-only advancement can notify with an empty event list.

The node serializes storage commit and resident publication. Reactor notification
and peer waits happen outside that lock. Nodes sharing storage do not share the lock.

**5. Synchronize peers.** Send events only after local storage, publication, and
reactor notification finish. The commit result describes the local write.
Retain `transaction.peer_sync()` before consuming the transaction to observe
`NotStarted`, `Pending`, `Complete`, `Failed`, or `Interrupted`. A peer refusal
leaves the local state and views committed. This first implementation waits for
one delivery attempt; a node-owned retry queue is future work. `Complete` means
the peers selected for that attempt acknowledged it, or no send was needed; it
does not promise that an offline peer has received the events.
`NotStarted` describes delivery before a confirmed local storage commit;
`Pending` begins when storage accepts the write. A canceled storage operation
can have an unknown outcome, so `NotStarted` is not proof that nothing was stored.

WASM exposes the retained signal as `transaction.peerSync()`; its `subscribe`
returns a subscription guard that the caller releases with `free()`. UniFFI
exposes `peer_sync_status` and `subscribe_peer_sync` with a retained subscription
guard. These report the same first-attempt status as the Rust signal.

An authenticated `RemoteTransaction` applies supplied events before phase 2 and
uses the same shared rebase, admission, recovery, and publication operations.
Every receiving node uses its own policy; a durable sender grants no exemption.
Locally committed history is not retroactively retracted by this branch, so
nodes whose policies disagree can retain divergent histories.

### State merging

`EntityState::merge_state` compares the prepared state's head with the current
head. It copies a strict extension, leaves equal or older history unchanged,
and applies missing events under a divergent head. The comparison's loaded
graph is reused to construct causal layers. `merge_state_from_base` accepts a
known base: it copies while the destination still matches that base, otherwise
applies the missing history under the prepared head. These operations support
catch-up; successful storage publication uses the stronger ordering rule above.
The existing serialized-snapshot `apply_state` still accepts only strict
extensions; its callers have not silently gained event-fetching behavior.


## Remote Event Application

Replication updates arrive via `NodeApplier` through two delivery mechanisms (see
[Node Architecture and Replication](node-architecture.md) for the full
protocol):

**Subscription updates** come in two forms:
- *EventOnly* -- the common incremental case.
- *StateAndEvent* -- used for initial subscription delivery and fetch responses.
  For an existing entity, `apply_and_commit_state` adopts the snapshot if it
  extends the resident; otherwise it applies the accompanying event batch.
  Snapshot adoption checks the events against its head without replaying their
  operations. Both paths persist all accompanying events atomically with the
  resulting state before publication. When storage refuses the write, the
  resident first takes in what storage holds, which the reactor hears of, and
  the decision is repeated against a fresh fork of it. An already-applied batch
  produces no change notification.

**Delta application** (fetch/query responses) similarly comes as either a
*StateSnapshot* (applied directly) or an *EventBridge* (events connecting the
requester's known head to the responder's).
Existing entities use the same snapshot coordinator with no accompanying
events: a concurrent snapshot leaves the resident unchanged, including on retry.

For every multi-event payload -- *EventOnly*, *StateAndEvent*, and
*EventBridge* alike -- the receiver validates and stages the whole batch, then
topologically sorts it by in-batch parent edges (`event_dag/ordering.rs`) and
applies parents before children. Sender order is not trusted: applying a child
before its staged parent would fast-forward the head past the parent, whose
operations would then be silently dropped as `StrictAscends`.


## How Events Are Applied

Received events use `RemoteTrxEntity::apply_events` to prepare and apply causal
layers on isolated working state. Locally minted events already describe the
working state. Readable `Entity` handles expose neither mutation nor event
application. Publication after storage does not repeat event preparation.

The head records the event IDs at the frontier of the entity's applied
history, with a [generation](event-dag.md#generations) for each tip.
Comparing those heads through the [event DAG](event-dag.md) determines
whether an incoming event extends, duplicates, or diverges from that history.
An update can be stored before it is applied to a resident entity, so storage
presence alone does not establish that its operations have been applied.
Comparison returns `Equal` or `StrictAscends` for an already-integrated update,
and application leaves the state unchanged.

### Guard Ordering

Creation and empty-head guards precede application:

1. **Creation event on a non-empty head.** A stored genesis identifies a
   re-delivery and is a no-op. If the genesis is absent and
   [storage is definitive](node-architecture.md#durable-vs-ephemeral-nodes),
   reject it as `Disjoint`. An ephemeral node may have adopted a snapshot
   without storing its genesis, so absence there requires causal comparison
   to distinguish re-delivery from a different genesis.

2. **Creation event on an empty head.** Comparison returns an empty meet.
   Layer construction loads the complete staged creation chain, and locked
   application checks the starting head before applying it.

3. **Update without a creation chain on an empty head.** Reject with `InvalidEvent`
   before comparison. A creation batch must supply the genesis and every parent
   of its subsequent updates in causal order.


### The Retry Loop

For a batch, preparation checks the generation bound in causal order against
an advancing head, then compares the batch's final tips against the starting
head once. All history reads and layer construction finish before application.
A preparation error rejects the whole batch without changing state or running
write-policy checks.

`EventLayers` holds natural causal layers, with concurrent events in the same
layer. Authenticated transaction policy checks the complete resulting write.
Subscription and query delivery use this node's received-event and received-state
validation hooks, preserving the original sender and attestations on retry;
subscriber read credentials do not grant write authority. If application or
admission fails, the working state is discarded. Other received entity items
continue independently.

State merging retries preparation if its destination head moves during history
retrieval, up to five attempts.
The comparison's [causal relation](event-dag.md#key-concepts) determines the layers:

| Relation | Action |
|----------|--------|
| `Equal` | Already integrated -- no-op |
| `StrictDescends` | Use the compared head as the meet; apply layers and replace the superseded tips |
| `StrictAscends` | Event is older than current state -- no-op |
| `DivergedSince` | True concurrency -- compute [event layers](event-dag.md#key-concepts) from the meet point, merge per-backend via [`apply_layer`](property-backends.md#the-propertybackend-trait), add the layers' membership additions, then advance the head through the newly applied events, preserving concurrent tips |
| `Disjoint` | Different lineage -- error |
| `BudgetExceeded` | DAG traversal too deep -- error |

Retries happen when the head moves between comparison and mutation (see
[TOCTOU protection](#toctou-protection) below).


## How State Snapshots Are Applied

`apply_state` handles full state snapshots rather than individual events. It
follows the same compare-then-mutate pattern but **cannot merge divergent
state** -- merging requires the per-operation detail that only events carry
(see [LWW Merge Resolution](lww-merge.md)).

| Relation | Result |
|----------|--------|
| `Equal` | `false`: already integrated |
| `StrictDescends` | `true`: load the snapshot's backends and memberships and advance the head |
| `StrictAscends` | `false`: older than the current state |
| `DivergedSince` | `false`: leave state unchanged; merging needs the underlying events |
| `Disjoint` / `BudgetExceeded` | Error |

When a new state arrives for an entity that may not exist locally yet,
`WeakEntitySet::with_state` handles the lookup: check the in-memory weak set,
then local storage, then create from the incoming state if neither has it.

`merge_state` accepts a decoded working state and resolves concurrency by
applying missing history from its head. If the prepared state strictly descends
from the destination, it copies the prepared state instead. `merge_state_from_base`
uses a caller-established base for that copy check and otherwise applies missing
history. Storage-conflict recovery uses these merge operations; post-storage
transaction publication needs only the base-head check described above.


## TOCTOU Protection

Because DAG comparison is async (and lock-free), the head can move between
comparison and mutation. The `try_mutate` helper serializes this:

```rust
fn try_mutate(&self, expected_head: &mut Clock, body: F) -> Result<bool, E> {
    let mut state = self.inner.write().unwrap();
    if &state.head != expected_head {
        *expected_head = state.head.clone();
        return Ok(false);  // head moved -- caller should retry
    }
    body(&mut state)?;
    Ok(true)
}
```

If the head moved, `apply_state` repeats comparison against the fresh value.
`apply_head` and `merge_state` similarly check the head under the write lock
before applying prepared layers and retry preparation on a conflict. These
state operations bound their retries to five attempts. Transaction `rebase`
has no retry loop; the enclosing storage attempt owns conflict recovery.


## Head Clock Evolution

The head clock evolves through three patterns:

**Linear extension** -- the common case. Head is `[A]`, event `B` arrives with
`parent=[A]`, comparison yields `StrictDescends`, head becomes `[B]`.

**Divergence** -- two events `B` and `C` are created concurrently from `A`.
After applying `B` (head=`[B]`), `C` arrives and comparison yields
`DivergedSince{meet=[A]}`. After layer-based merge, head becomes `[B, C]` --
a multi-element clock indicating concurrent tips.

**Merge** -- event `D` arrives with `parent=[B, C]`, matching the current head
exactly. Head collapses back to `[D]`.


## Persistence Ordering

Events become durable together with the canonical state referencing them (see
[The Staging Pattern](event-dag.md#the-staging-pattern) and
[Crash Safety](retrieval.md#crash-safety)). Events, canonical state,
entity-model associations, and every affected model projection commit in one
exact-head storage batch. Event insertion is content-addressed and idempotent.

This gives clean crash recovery semantics:

- A failed or conflicting `StorageTransaction::commit` exposes none of its new events,
  canonical states, associations, projections, or index changes.
- A successful `StorageTransaction::commit` exposes all of those changes together.


## Key Invariants

1. **Atomic head, membership, and backend updates.** All three live under a
   single `RwLock` and are always updated together.

2. **TOCTOU protection on every mutation path.** Compare-then-mutate is
   serialized with bounded retries (5 attempts).

3. **Creation event idempotency.** Re-delivery is detected by the durable fast
   path or by BFS (`StrictAscends`). Neither corrupts state.

4. **Transaction snapshot isolation.** The resident entity is not modified until
   commit phase 5.

5. **Discoverable history; atomic event/state persistence.** During application,
   BFS can read the incoming event, retained fork events, and stored history.
   Events must be durable with the state whose head references them.

6. **StateAndEvent divergence fallback.** When `apply_state` does not apply
   the incoming state (divergence, or the state is older than what the
   receiver has), the applier falls back to atomic application of the
   accompanying batch. It does not assume that batch contains the snapshot's
   entire history or fetch its head events as a substitute on retry.
