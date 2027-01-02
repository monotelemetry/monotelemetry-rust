# monotelemetry-core

Libraries and framework adapters can record events in the active scope without choosing a destination. The application configures its emitter and sinks through [monotelemetry](https://docs.rs/monotelemetry).

```sh
cargo add monotelemetry-core
```

```rust
use monotelemetry_core::{Context, Scope, dispatch, event::Body};

pub fn uploaded(file_id: &str, size_bytes: u64) {
    let _file = Scope::bind(Context::current().with("file_id", file_id));
    if let Some(event) = dispatch::prepare("file.uploaded") {
        event.emit(|_, _| Body::from_iter([("size_bytes", size_bytes.into())]));
    }
}
```

The `Context` examples use the application crate name. In a library that depends only on this crate, import `monotelemetry_core as monotelemetry` to run them.

To route library events to a specific emitter, hold the guard returned by `Scope::bind(emitter)` while calling the library.

See the [Rust guide](https://monotelemetry.io/docs/sdk/rust) for task propagation and delivery.
