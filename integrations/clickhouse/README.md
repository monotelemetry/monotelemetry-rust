# monotelemetry-clickhouse

Write batches of events to a ClickHouse table in the client’s selected database.

Set `CLICKHOUSE_URL` to the HTTP endpoint. The example uses the default user and database. Configure the client with a user that can create tables and insert rows. The sink creates `events` if it’s missing.

```sh
cargo add monotelemetry monotelemetry-clickhouse
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry::{Context, Scope};
use monotelemetry_clickhouse::{clickhouse::Client, ClickHouseSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::default().with_url(std::env::var("CLICKHOUSE_URL")?);
    let sink = ClickHouseSink::builder(client, "events")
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/clickhouse#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
