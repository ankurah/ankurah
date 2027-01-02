# Peer request streams

A peer connection carries many independent, ordered, bidirectional exchanges.
Either peer can open one. A request travels in one direction and its reply in
the other. Closing the request half leaves the reply half usable.

## Opening a Fetch

Await `Node::request` with the operation metadata to get a typed sink and
stream. For a duplex Fetch the peer has already authorized the selection
and read its initial matches when this await returns. The caller can then
choose the next head based on the first result, all within one request.

```rust
use futures::{SinkExt, TryStreamExt};

let mut fetch = node.request(peer, &credentials, proto::Fetch { selection }).await?;
anyhow::ensure!(!fetch.requires_close(), "this example needs incremental authorization");

fetch.send(first_known).await?;
let first = fetch.try_next().await?.expect("one result per head");
let next = choose_next(&first);
consume(first).await?;

if let Some(known) = next {
    fetch.send(known).await?;
    consume(fetch.try_next().await?.expect("one result per head")).await?;
}

fetch.close().await?;
while let Some(item) = fetch.try_next().await? {
    consume(item).await?;
}
```

`send` takes a `proto::KnownEntity` containing the entity ID and its head.
The Ankurah Stream entry point contains `Request` and `Selection`.
The writer attaches a typed `Ref<Request>` to each `FetchMember`. The
server checks the reference and any required signature before comparing
heads. The reverse stream starts with a `Reply` matching the peer
and request ID. Results follow in member order.

`FetchItem::Delta` carries one snapshot or event bridge. Unchanged, missing
and withheld entities all yield `FetchItem::NoDelta(id)`. Only after a clean
request ending can the server identify the remaining matches and send
those snapshots in selection order. Dropping the handle abandons the request.

When inputs are independent, `with_inputs` drives both directions and closes
the writer when the producer ends. This also works when policy requires a
complete list. Sending all inputs before reading can stall on a full pipe.

```rust
let request = node.request(peer, &credentials, proto::Fetch { selection }).await?;
let mut replies = request.with_inputs(known_heads);
while let Some(item) = replies.try_next().await? {
    consume(item).await?;
}
```

`known_heads` is a stream of `KnownEntity`. Use `request.split()` for
independent asynchronous producers and consumers. Drive both halves and
drain the reader through `None` to detect truncation. See the
[executable examples](../../tests/tests/peer_stream.rs).

The internal Context path drives both halves. It can send an empty
ending while waiting for acceptance. No local ID or clock leaves until the
selection has a matching acceptance. Explicit `send` always flushes.
With `with_inputs`, consecutive ready heads may share a flush or signature.
A pending producer, full correlation channel or half-close flushes the group.
The server flushes its first answer and polls for the next head before
waiting. Ready heads can share a reply flush, up to the checkpoint window.
If a read stalls, the server flushes pending replies before resuming that
read. A producer can pause for a reply without closing its request.

## Choosing the operation

| Opening passed to `Node::request` | Send | Read | When replies start |
| --- | --- | --- | --- |
| `Fetch { selection }` | `KnownEntity` | `FetchItem` | Each head if both policies opt in, otherwise deltas after close |
| `Get` | `EntityId` | `GetResult` | Each ID |
| `GetEvents` | `EventId` | `EventResult` | Each ID |
| `GetBatch` | `EntityId` | `GetResult` | After group authorization and batch read checks |
| `SubscribeQuery { query_id, selection, version }` | `KnownEntity` | `EntityDelta` | After close and query installation |
| `CommitTransaction { id }` | `Attested<Event>` | `TransactionId` | After close and atomic commit |

These are the low-level peer operations. `Context::fetch`, `fetch_one`
and `query` keep their application interfaces. Normal peer-assisted Fetch
and initial subscription delivery validate and apply deltas before pulling
more. A failed item does not discard good siblings. A failed exchange
can leave earlier verified data in the local cache. Reading the raw handle
alone does not apply deltas or issue application receipts.

Each lookup has its own authorization and correlation ID. A Get distinguishes
denied and absent. A missing or withheld event gives the same unavailable
outcome. Use `GetBatch` when authorization depends on the group. The complete
request and response enums are still used for policy, atomic operations and
message-only test peers. The simulator requires close and its event replies
contain only found events.

A caller that knows several event IDs can already pass them to
`request(peer, &credentials, proto::GetEvents).await?.with_inputs(ids)`.
For a dependent walk the next ID can be written as soon as its child
arrives. Keep that exchange separate from Fetch. A Fetch consumer waiting
for an ancestor may have stopped reading snapshots, and that stream's
window may be full. The request writer has already closed when the server
sends remaining matches. The ancestor needs independent progress, per-event
authorization and its own correlation. The cache fallback currently chooses
a durable peer per miss and checks completion before storing the event.

## Authorization and memory

Both peers must opt in through `PolicyAgent::fetch_authorization`.
The server advertises this in Presence and checks it again on opening.
An opting-in policy signs and checks the selection with an empty known
list. Each state must still pass retrieval and read checks, including
known entities that have left the query. Every event in a bridge must be
authorized before disclosing its first event. The receiver checks each
record and applies its own validation policy.

`FetchAuthorization::Selection` checks the opening once. The JWT agent
uses `Revalidate`, which checks that same opening against the current keys
before each head and each additional snapshot. A failed check or a change
of identity terminates the exchange. Each check incurs token verification
work. The default `Complete` authenticates the whole list.

A policy that needs all the heads can keep the default. In that case
`requires_close()` is true and the peer verifies the complete request
before generating any deltas. Credentialless catalog queries also use
this path. Separately, `request_auth_ignores_members` lets a sender write
members directly when its credentials are independent of the list. This
does not relax the receiver's authorization or atomicity requirements.

## Selection and memory

Outstanding lookup IDs have a 64 KiB correlation budget. A bridge, transaction,
group-authorized read or whole-list signature may still require a collection.
The public Context APIs still return views or a live query.

`StorageEngine::scan_states` yields fallible rows in selection order.
`fetch_states` collects them. A native scan can own a local cursor, so drain
it before awaiting peer I/O. Sled and SQLite hand off rows from a blocking
worker. For a head projection, Sled retains only the IDs and clocks on
that worker and returns the completed list after a successful scan.
PostgreSQL uses a row stream with memberships in the same query.
SQL engines can project just identity and clock when the database handles
the entire predicate, order and limit. IndexedDB projects inside the active
transaction, then rechecks each requested row in a fresh read. An intervening
edit can cause `SelectionChanged`. Rust-side global sorts can still retain
matching rows. A finite limit bounds the common sort to two runs of that size.

Ordinary Fetch keeps an ordered set of selected IDs and clocks. It releases
state buffers during the scan and loads a selected state only when needed.
The selected ID and clock must still agree. If a selected row changed, the
server finishes correlating inputs and sends a terminal failure. The node
reopens with fresh local heads using its conflict retry policy. Truncation is
an error. A raw caller sees `RequestError::SelectionChanged` and owns retry.
A compact selection does not provide the versioned capture needed for digest
comparisons.

## Live subscriptions

The reply to SubscribeQuery is finite. The server installs the watcher before
returning initial matches, keeps resident handles and snapshots each entity at
delivery. A separate ordered stream serves all pushes in one direction on a
registration. The receiver accepts a push while a subscription is requested or
established. A push cannot establish it. Initial replies and later operations
keep making progress while the live stream is open.

Before queueing a live member, the server checks the exact outgoing snapshot
against the current relevant subscriptions. If none allows that state, the
server omits the member. If a subscription permits the state but none permits
both the state and its events, the server sends only the authorized snapshot.

Each `Update` carries a fresh ID and both addresses. Each `UpdateMember`
references its own header and includes predicate relevance, an event count
and optionally a `Snapshot`. `Change` records follow in order.
`UpdateEnd` names the header. A verified entity can be applied immediately.
The reactor retains changes until this boundary for one notification, even
when some items fail. A truncated update publishes any durable prefix and
cannot earn a success receipt. The reverse stream carries receipts
in order. Sending later updates does not wait for a round trip per receipt.

Reactor callbacks are synchronous. A peer's writer queues immutable payloads
and charges the materialization budget for pending bytes, releasing each
item as it is sent. An outstanding receipt retains only its correlation data.
The sender checks the 256 MiB backlog budget between publications so the
last admitted publication can finish. It can exceed the budget by that one
publication. The receiver separately bounds event bytes and change metadata
retained for one reactor notification. It releases that accounting at
`UpdateEnd`. Lost reads, failed persistence, a broken stream or a full backlog
close the registration for resubscription. A writer nearing the u32 slot limit
drains receipts, finishes both halves and opens a successor between updates.

## Wire and trust

Each direction carries one Ankurah Stream. The connector selects integrity
locally. A caller cannot change mode in the middle of an exchange. Both
modes enforce the same addresses, request IDs, references, authorization,
structural checks and explicit ending. A clean transport EOF must follow
the terminator. Application attestations and causal proofs have their own
validation rules.

- Local process uses unsigned streams over private duplex pipes. Use
  `LocalProcessConnection::new_signed` to exercise signing locally.
- Iroh uses unsigned streams on the same QUIC connection that carried
  Presence. Its endpoint identity authenticates the channel. Applications
  must still decide who can register a node ID or access data.
- WebSockets default to signatures. To rely on transport integrity, opt in
  with `WebsocketServer::new(node).trust_transport()` and
  `WebsocketClient::builder(node, url).trust_transport().build().await?`.
  In a browser use `WebsocketClient::new_trusting_transport(node, url)`.
  Every hop, including any TLS terminator or reverse proxy, must be trusted.
  Never infer trust from a claimed address or forwarded header.

On unsigned exchanges the sender chooses a fresh ID for references. Each
complete write can be consumed immediately. No stream signatures, transcript
hashes or per-exchange challenges are needed. The connector must preserve
byte integrity, ordering and separation between exchanges. End counters
detect incomplete records and truncation. They do not detect arbitrary
changes to payloads.

Presence advertises the public key once even when a connector uses unsigned
streams. On signed exchanges a peer must use the advertised key.
That key lasts for the node instance. It establishes continuity with the
admitted registration. Applications remain responsible for authenticating
the connection. Each receiver on a signed pipe supplies a fresh 28-byte
Stream ID as a challenge. Both sides read and write concurrently. WebSockets
exchange two fresh challenges once per registration. For each direction the
Stream ID is the first 28 bytes of SHA-256 over the following concatenation
in order. The domain is the ASCII string `ankurah-peer/numbered-stream/v1`
followed by a zero byte, then the receiver and sender challenges, then their
respective 32-byte Presence keys and finally the big-endian u64 stream number.
Reusing a number, even after reset, would break replay protection.

`ListReader::signed` accepts consecutive anonymous writes starting at slot zero.
A checkpoint by the expected key must cover each write before delivery.
The peer protocol opts into a window ending at 32 writes or the write that
reaches 64 KiB, whichever comes first. The last write can be a large entity.
A full window requires a checkpoint before the next payload. A consumer
can release each verified item and retain only the entry point identity
for reference checks. No entity graph or history of signatures accumulates.
Completion requires a signed ending, terminator and transport EOF. A verified
prefix can survive a later failure. Atomic operations wait for completion.
A lost reply after a commit cannot establish whether the commit ran.

The default 16 MiB Stream frame limit bounds individual encoded writes, including
a snapshot's metadata. The 256 MiB collection budget applies to materialized
operations and to a single collected bridge. The stream dictionary permits 128
definitions. Independent reads and incrementally applied Fetch results do not
inherit a lifetime byte or checkpoint budget. Slot indices and wire counters
still have their format limits.

## Connector contract

Implement `PeerSender::streams`, `PeerStreams::open` and `PeerStreams::abort`. Dispatch incoming
streams through `NodeComms::handle_stream`. Give each registration a fresh
local `ConnectionId`. Use that token when deregistering so late cleanup cannot
remove a replacement. A stalled request handler must leave dispatch running.

| Connector | Mapping |
| --- | --- |
| Local process | One 64 KiB Tokio duplex pipe per exchange |
| Iroh | One control stream opened by the accepting endpoint, then one QUIC bidirectional stream per exchange |
| Native and browser WebSockets | Binary messages starting with AKS, one opcode byte, a big-endian u64 stream ID and optional data |

The server sends its Presence followed immediately by HELLO (5) or
HELLO_TRUSTED (6) with ID zero and a fresh 28-byte challenge. The client sees
the server’s signing preference before admission and can open its first
stream without a separate handshake round trip.
The client sends Presence before its own offer. A peer may also send its
offer at first open. Neither side accepts an OPEN before registration and
the peer offer. Only two HELLO_TRUSTED offers select unsigned streams.
All other pairs require signatures. A repeated or reflected HELLO fails
the connection.
Clients open odd IDs starting at 1. Servers open even IDs starting at 0.
OPEN (0) must use the next number in steps of two. DATA (1) carries one byte to
64 KiB of payload. Each direction starts with 2 MiB of credit per stream.
CREDIT (2) restores 64 KiB after the application consumes that many bytes,
including reads across frame boundaries. FIN (3) half-closes and RESET (4)
abandons both directions. Late frames may cross a reset. All WebSocket
exchanges share TCP congestion and the socket writer.

The WebSocket mux budgets 256 MiB per registration for its receive queues.
Each open reserves space for a first 64 KiB frame. Larger queues are charged
by allocated capacity. Draining a large queue releases the extra reservation.
An open or growing queue that exceeds the budget fails individually. This
limits idle opens as well as unread data. It does not account for decoded
records, browser buffers, socket queues or concurrent application work.
Neither budget limits the total bytes transferred over a healthy stream.

## Schema choices

The sibling protocol crate avoids a dependency cycle through the component
derive crate. The 21 [minted components](src/record.rs) replace buffered
request, response and live update bodies on the production wire.

| Protocol responsibility | Stream components |
| --- | --- |
| Addresses, request ID, method, credentials and errors | `Request`, `Reply`, `Failure` |
| A Fetch selection and its referenced heads | `Selection`, `FetchMember`, `NoDelta` |
| Initial subscription, acknowledgement and complete-list heads | `Subscription`, `Subscribed`, `Known` |
| Independent lookup, grouped IDs, event IDs and unavailable states | `Lookup`, `Identity`, `EventKey`, `Unavailable` |
| Shared entity, event, bridge and causal assertion payloads | `Snapshot`, `Change`, `Bridge`, `Proof` |
| Atomic request and acknowledgement identity | `Transaction` |
| Ordered live delivery and receipts | `Update`, `UpdateMember`, `UpdateEnd` |

A component can appear alongside others in one insertion. For instance, an
event lookup combines `Request` with `EventKey`. Its reply combines `Reply`
with `Change` or indicates an unavailable event in the reply method. The
reader checks required components and allows optional extensions. Opaque
leaf fields still use the existing Bincode encodings. Changes inside those
fields need separate compatibility decisions. Peer exchanges use [Ankurah Stream version 2](../../stream/WIRE.md).

The WebSocket and Iroh handshakes begin with a Bincode Presence. Its
stable prefix is the Message variant (zero as a little-endian u32),
node ID, durable flag and release protocol version. The stream signing
key and incremental Fetch flag follow. A connector can refuse a different
version before trying to decode those extra fields. A compatible prefix
alone never admits a peer. Registration still requires a complete Presence.
The release protocol version remains 2 throughout 0.11 development.
Earlier development builds can advertise the same version with different
fields or Stream syntax. Deploy matching builds together.

Reuse the delta records for repair deliveries with their own authorization,
causal coverage and receipts. Keep Presence, unsubscribe and transport framing
small. Persisted event and state encodings and identity preimages stay stable.
Changing those would require a separate migration.

## Digest integration and review

Transport-independent capture and comparison can land separately. The narrow
integration point for repair is one exchange tied to the admitted peer,
capture and request. Register the expected identities before writing the
request. Add a repair header, requested member records and an explicit
unavailable result. Reuse `Records::delta` and `Incoming::delta` for the data.
Keep the current authorization, causal coverage checks and acknowledgement of
application. Only complete after both the result and all required applications
arrive. Release the capture on completion or cancellation. Adaptive span pages
still depend on earlier answers.

A repair that continues to use a separate buffered comparison update will
still encounter that path's aggregate size limit. Its cumulative comparison
work policy is a separate decision. Neither policy is changed here.

Before freezing the wire, review the mints and their required fields, the
matching-version rollout and the change in Fetch notification granularity.
The public peer benchmark covers cold and unchanged reads, initial
subscriptions and live edits on local process, loopback WebSocket and
WebSocket with 10 ms added each way. The Iroh connector lives in its
own Cargo workspace to keep Iroh out of browser dependency resolution.

## Exercising the paths

The [runnable caller example](../../tests/tests/peer_stream.rs) opens a
Fetch, inserts a new match after the server captured its selection, and
waits for each of two deltas before finishing the writer. The final read
returns only the remaining original match. Run from the repository root.

```sh
cargo test -j 2 -p ankurah-proto-stream -p ankurah-websocket-stream --lib
cargo test -j 2 -p ankurah-tests --test peer_stream --test update_batch_containment --test adversarial_wire
cargo test -j 2 -p ankurah-storage-sled -p ankurah-storage-sqlite -p ankurah-storage-postgres --lib
cargo test -j 2 -p ankurah-tests --test peer_stream long_duplex_read -- --ignored
cargo test -j 2 -p ankurah-proto-stream incremental_records -- --ignored
cargo test -j 2 --manifest-path connectors/iroh/Cargo.toml
```

For a real browser exchange, build the WASM client test executable and the
native fixture first. Start the fixture with
`cargo test -j 2 -p ankurah-tests --test peer_stream browser_fixture -- --ignored`.
During its 45-second lifetime, run `wasm-bindgen-test-runner --include-ignored`
on the WASM binary produced by
`cargo test -j 2 --target wasm32-unknown-unknown -p ankurah-websocket-client-wasm --lib --no-run`.
Use matching wasm-bindgen and ChromeDriver versions. The browser uses
IndexedDB and connects to a temporary Sled node on loopback port 47651.
