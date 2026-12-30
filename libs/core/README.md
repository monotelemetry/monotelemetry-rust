# monotelemetry-core

Libraries and framework adapters can record events in the active scope without choosing a destination. The application configures its emitter and sinks through [monotelemetry](https://docs.rs/monotelemetry).

```sh
cargo add monotelemetry-core
```

```rust
use monotelemetry_core::{Body, Scope};

pub fn uploaded(file_id: &str, size_bytes: u64) {
    let file = Scope::current().with("file_id", file_id);
    file.emit("file.uploaded", || Body::from([("size_bytes", size_bytes.into())]));
}
```

See the [Rust guide](https://monotelemetry.io/docs/sdk/rust) for task propagation and delivery.
