# monotelemetry-scopedb

Append events to a ScopeDB table through a buffered stream.

[Create the events table](https://monotelemetry.io/docs/scopedb#create-the-table) before running this example. Set `SCOPEDB_ENDPOINT` and `SCOPEDB_API_KEY` for your ScopeDB instance.

```sh
cargo add monotelemetry monotelemetry-scopedb
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry_scopedb::{scopedb_client::Client, ScopeDBSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(std::env::var("SCOPEDB_ENDPOINT")?)
        .api_key(std::env::var("SCOPEDB_API_KEY")?)
        .build()?;
    let sink = ScopeDBSink::new(client.table("events"))?;
    let app = monotelemetry::init("uploads", sink)?;
    {
        let _file = monotelemetry::Scope::current()
            .with("project_id", "P7")
            .with("file_id", "F42")
            .enter();
        monotelemetry::event!("file.uploaded", size_bytes = 4096);
        monotelemetry::event!("file.indexed", page_count = 3);
    }
    app.shutdown().await;
    Ok(())
}
```

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/scopedb#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
