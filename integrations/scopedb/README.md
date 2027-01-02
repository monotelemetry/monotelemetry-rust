# monotelemetry-scopedb

Append events to a ScopeDB table through a buffered stream.

Set `SCOPEDB_ENDPOINT` and `SCOPEDB_API_KEY` for your workspace. The key needs permission to read the catalog, create tables and append rows. The sink creates `events` if it’s missing.

```sh
cargo add monotelemetry monotelemetry-scopedb
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry::{Context, Scope};
use monotelemetry_scopedb::{scopedb_client::Client, ScopeDBSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(std::env::var("SCOPEDB_ENDPOINT")?)
        .api_key(std::env::var("SCOPEDB_API_KEY")?)
        .build()?;
    let sink = ScopeDBSink::builder(client.table("events"))
        .auto_create_table(true)
        .build()
        .await?;
    monotelemetry::init("uploads", sink.clone())?;
    {
        let file = Context::current()
            .with("project_id", "P7")
            .with("file_id", "F42");
        let _guard = Scope::bind(file);
        monotelemetry::event!("file.uploaded", size_bytes = 4096);
        monotelemetry::event!("file.indexed", pages = 3);
    }
    sink.shutdown().await;
    Ok(())
}
```

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/scopedb#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
