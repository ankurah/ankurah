Derive a component from a Rust struct.

Every Component requires a mint file. The derive looks beside the
Rust source for the struct name in snake case with an `.evpack` extension.
For example, `ApplicationSeed` uses `application_seed.evpack`. Set
`#[component(mint = "seeds/app.evpack")]` to override the path.
The mint supplies the component label, component ID and property IDs.
Compilation fails if the mint is missing or disagrees with a field's name,
optionality, or value type. With Core enabled, the storage backend must also match.

With the default `ankurah` features, `#[derive(Component)]` on `Artist` generates three types.

- The `core` feature adds `ArtistView` and `ArtistMut` for queries and transactions.
  Use `#[component(no_core)]` to omit them for this component.
- The `stream` feature adds `ArtistStreamView` for reading a stream.
  `#[component(no_stream)]` omits this view. Core views can still be
  exported when Core's stream conversions are enabled. The stream view
  follows the live entity. Use `reader.events()` to see each write's fields.
  Getters keep their field names. When a field is named `cast`, `take` or
  `materialize`, the corresponding helper is named `cast_components`,
  `take_entity` or `materialize_component`, with trailing underscores as needed.

With Core enabled, the derive also generates a constant named `Artist` for use in
`MEMBEROF` predicates. Use `#[component(no_marker)]` to keep that name free for
your own value. You can still pass the resolved `ComponentId` to `MEMBEROF`.

Every component implements `BaseComponent`, even with both features disabled.
Use `#[component(must_understand)]` to require typed readers
to include this component whenever the entity has it.

Applications import the derive from `ankurah`. Internal crates can set
`core_path` and `stream_path` to use the runtime crates directly.
Each path requires the corresponding derive feature. When using
`ankurah_derive` directly with explicit paths, name each runtime to use.

Reference getters recognize `Ref<T>` and `Option<Ref<T>>`, including qualified paths, and return
awaitable `ViewRef`s. A stream view requires a stream view for each reference target.
Type aliases remain ordinary property values. Use `Ref::get` to follow an aliased reference.
Materialization and foreign bindings retain plain reference values.
