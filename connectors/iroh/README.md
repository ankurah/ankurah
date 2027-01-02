# Ankurah over Iroh

Register `IrohServer` with the application's Iroh router under `ALPN`.
Use `IrohClient` with the application's endpoint and the remote endpoint address.
The endpoint owner chooses its secret key, reachability and admission policy.
See [the loopback example](tests/intro.rs).

The accepting endpoint opens the first bidirectional stream for Presence,
ordered updates and acknowledgements. Either endpoint can then open a new
bidirectional QUIC stream for each request and response. The node verifies
and authorizes the records. A QUIC endpoint identity does not grant read access.

This crate builds separately so the application's Iroh and TLS dependency
choices stay out of the browser workspace. Run
`cargo test --manifest-path connectors/iroh/Cargo.toml` from the repository root.
