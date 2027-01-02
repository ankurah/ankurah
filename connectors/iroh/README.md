# Ankurah over Iroh

Register `IrohServer` with the application's Iroh router under `ALPN`.
Use `IrohClient` with the application's endpoint and the remote endpoint address.
The endpoint owner chooses its secret key, reachability and admission policy.
See [the loopback example](tests/intro.rs).

The accepting endpoint opens the first bidirectional stream for Presence
and control messages. Either endpoint can then open bidirectional QUIC
streams for request and response pairs or ordered live updates and receipts.
These use unsigned Ankurah Streams. Both halves rely on the same authenticated
QUIC connection as Presence. An endpoint ID does not prove ownership of a
claimed Ankurah node ID or grant read access. The application controls peer
admission, and the node checks authorization for the records.

This crate builds separately so the application's Iroh and TLS dependency
choices stay out of the browser workspace. Run
`cargo test --manifest-path connectors/iroh/Cargo.toml` from the repository root.
