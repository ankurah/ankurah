# Peer request streams

A peer connection carries many independent, ordered, bidirectional exchanges.
Either peer can open one. A request travels in one direction and its reply in
the other. Closing the request half leaves the reply half usable.

## Choosing the operation

* Use `Node::get_stream(peer, credentials, ids, consume)` for a sequence of
  independent identity reads. The producer can wait for an earlier result
  before supplying another ID. Each callback receives one owned result.
  Returning an error abandons the exchange. Returning success releases the
  result unless the caller kept it. See [the integration tests](../../tests/tests/peer_stream.rs).
* Use `Node::request` for the existing whole-operation API. Its Get, GetEvents,
  Fetch, SubscribeQuery and CommitTransaction variants all use streams on the
  production connectors. Existing message-only test doubles and the deterministic
  simulator can still dispatch requests as messages.
* A normal peer-assisted Fetch consumes the response one entity at a time.
  The sender checks read policy before generating each delta. The receiver
  passes each complete delta to the existing applier and releases its event
  cache. A failed item does not discard good siblings. Completion requires a
  verified ending and successful application. A failed fetch can leave earlier
  verified data in the local cache.

A streamed lookup is one complete Get per ID, with its own signed request,
authorization, correlation ID and result. It preserves the difference between
denied and absent. The receiving policy validates each returned state before
the callback. Explicit batch Get keeps its batch policy semantics. The node
never silently splits a signed batch. Query predicates, catalog exceptions,
event checks and transaction validation still belong to Core.

Query selection currently requires all known heads and the storage API returns
a vector of states. Subscription setup retains its baseline and transactions
retain their events. An event bridge is a single policy and application unit.
The entire bridge must be authorized before disclosing its first event.
A cursor in storage would be necessary to bound the memory of a broad scan.

## Wire and trust

Each receiver provides a fresh Stream ID as a fixed-width challenge. Both
peers send and read challenges concurrently. Each direction then carries one
Ankurah Stream with the requested ID, signed by the node key advertised in
Presence. The key lasts for the node instance. It establishes continuity with
the admitted peer. Applications remain responsible for authenticating the
connection. An Iroh endpoint ID, a Presence claim and a policy credential
have different roles.

`SignedList` accepts consecutive anonymous writes, starting at slot zero.
Each write needs a checkpoint by the expected signer before delivery. The
decoder retains its dictionary, counters, partial frame and at most one
pending item. It builds no entity graph or list of past signatures. A
signed ending, terminator and transport EOF are all required. A valid prefix
can survive a later failure. Atomic operations wait for completion before
execution. A lost reply after a commit cannot establish whether the commit ran.

The default 16 MiB Stream frame limit bounds individual encoded writes, including
a snapshot's metadata. The 256 MiB collection budget applies to materialized
operations and to a single collected bridge. The stream dictionary permits 128
definitions. Independent reads and incrementally applied Fetch results do not
inherit a lifetime byte or checkpoint budget. Slot indices and wire counters
still have their format limits.

## Connector contract

Implement `PeerSender::streams` and `PeerStreams::open` and dispatch incoming
streams through `NodeComms::handle_stream`. Give each registration a fresh
local `ConnectionId`. Use that token when deregistering so late cleanup cannot
remove a replacement. A stalled request handler must leave dispatch running.

| Connector | Mapping |
| --- | --- |
| Local process | One 64 KiB Tokio duplex pipe per exchange |
| Iroh | One control stream opened by the accepting endpoint, then one QUIC bidirectional stream per exchange |
| Native and browser WebSockets | Binary messages starting with AKS, one opcode byte, a big-endian u64 stream ID and optional data |

WebSocket clients open odd IDs and servers open even IDs in increasing steps
of two. The operations are OPEN (0), DATA (1), CREDIT (2), FIN (3) and RESET
(4). Each direction may send one DATA frame of up to 64 KiB before the reader
returns credit by consuming the last byte. FIN half-closes, RESET abandons both
directions. Late frames may cross a reset. Credit bounds buffered data per
exchange. All WebSocket exchanges share TCP congestion and the socket writer.
There is no global limit on the number of concurrent exchanges here.

## Schema choices

The sibling protocol crate avoids a cycle through the component derive crate.
The mints in [record.rs](src/record.rs) describe the request and reply headers,
lookup, identities, known heads, selections, subscription and transaction
metadata, snapshots, events, bridges, proofs, unavailability and errors.
The reader checks required components and allows optional extensions.
Opaque leaf fields still use the existing Bincode encodings. Changes inside
those fields need separate compatibility decisions. The handshake changed
within the unreleased 0.11 protocol version. Deploy matching peers together.

The next useful conversion is the data in subscription updates and repair
deliveries. Reuse the delta records and preserve each delivery's ordering,
authorization, application and acknowledgement requirements. Leave Presence,
unsubscribe, acknowledgements and transport framing small. Keep persisted
event and state encodings and identity preimages stable. Converting those
would require a separate migration.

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
Measure WebSocket credit turnaround on a high-latency link before tuning its
window. The Iroh connector lives in its own Cargo workspace to keep Iroh out
of browser dependency resolution.

## Exercising the paths

Run from the repository root.

```sh
cargo test -j 2 -p ankurah-proto-stream -p ankurah-websocket-stream --lib
cargo test -j 2 -p ankurah-tests --test peer_stream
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
