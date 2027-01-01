# monotelemetry-core

Libraries and framework adapters can record events in the active scope without choosing a destination. The application configures its emitter and sinks through [monotelemetry](https://docs.rs/monotelemetry).

```sh
cargo add monotelemetry-core
```

```rust
use monotelemetry_core::{Context, Scope, dispatch, event::Body};

pub fn uploaded(file_id: &str, size_bytes: u64) {
    let file = Scope::current().with(Context::current().with("file_id", file_id));
    dispatch::emit(&file, "file.uploaded", || Body::from([("size_bytes", size_bytes.into())]));
}
```

The `Context` examples use the application crate name. In a library that depends only on this crate, import `monotelemetry_core as monotelemetry` to run them.

To route events to a specific emitter, pass `Scope::current().with(&emitter)` to a library that accepts a `Scope`.

See the [Rust guide](https://monotelemetry.io/docs/sdk/rust) for task propagation and delivery.
