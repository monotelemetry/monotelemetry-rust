Record events with `event!` and bind context fields to a function with `#[scope]`. Both macros are available from [monotelemetry](https://docs.rs/monotelemetry).

```rust
use monotelemetry::sink::TerminalSink;

#[monotelemetry::scope(project_id, file_id = id)]
fn index(project_id: &str, id: u64) {
    monotelemetry::event!("file.indexed", page_count = 3);
}

monotelemetry::init("indexer", TerminalSink::new()).unwrap();
index("P7", 42);
```
