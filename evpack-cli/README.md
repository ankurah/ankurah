# evpack

`evpack mint` creates a component's model, property and membership definitions as
creation events in an `.evpack` file. Mint a component once and keep the file in
source control. Running the command again creates different entity IDs.

This command mints an `Album` with a required title and an optional year.

```sh
cargo run -p ankurah-evpack-cli -- mint \
  --label org.example.album --name Album \
  --property title:lww:string \
  --property year:lww:i64:optional \
  --out album.evpack
```

Every derived `Component` needs a mint. By default the derive looks for the
snake-case struct name followed by `.evpack` beside the Rust source file.
For this example, place `album.evpack` beside the file declaring `Album`.
Use `#[component(mint = "mints/album.evpack")]` to override that relative path.

```rust
use ankurah::Component;

#[derive(Component)]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub year: Option<i64>,
}
```

Give `--property NAME:BACKEND:VALUE_TYPE[:optional]` once for each field, in
field order. Property names use the derive's lowercase spelling. The file
supplies the label and IDs. The derive rejects inline labels, IDs and rename hints.

Without `--out`, the command prints the file to standard output. With `--out`,
it writes a temporary file beside the destination and publishes the completed
file without replacing anything already there.

The derive reads the file at compile time and embeds its events in the
component descriptor. Core receives those events as bytes; it does not read
`.evpack` files at runtime. Editing an event's values while keeping its old ID
will fail compilation because the event's content determines its identity.

Field names and optionality must match the file at compile time. The catalog
checks backend and value types at first use and refuses mismatches before
installing the definitions.

At first use, both durable and ephemeral nodes install the bundled events in
their own local storage. This does not send a request for a durable peer to
install them. All creation events included in the file travel with the
component, including predefined entities; the `mint` command itself emits
only the component's definitions.
