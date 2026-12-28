# monotelemetry-core

Shared event types and delivery interfaces for Rust integrations. Application code can import the same types from [monotelemetry](https://docs.rs/monotelemetry) and use its `event!` macro. Depend on this crate directly when implementing a sink or framework adapter.

```sh
cargo add monotelemetry-core
```

A sink receives each event with its own body, the emitter’s source and the context active at emission.

```rust
use monotelemetry_core::{Emitter, Event, Fields, Sink, Value};

struct Console;

impl Sink for Console {
    fn emit(&self, event: Event) {
        println!("{} {:?}", event.name, event.context.get("file_id"));
    }
}

fn main() {
    let app = Emitter::builder().sink(Console).build();
    let file = app.scope().with("file_id", "F42");
    file.emit("file.uploaded", Fields(&[("size_bytes", Value::Uint(4096))]));
}
```

See the [Rust guide](https://monotelemetry.io/docs/sdk/rust) for task propagation and delivery.
