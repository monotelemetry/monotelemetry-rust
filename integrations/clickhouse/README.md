# monotelemetry-clickhouse

Write batches of events to a ClickHouse table in the client’s selected database.

[Create the events table](https://monotelemetry.io/docs/clickhouse#create-the-table) before running this example. Set `CLICKHOUSE_URL` to the HTTP endpoint. The example uses the default user and database. Configure authentication and the database on the client when needed.

```sh
cargo add monotelemetry monotelemetry-clickhouse
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry_clickhouse::{clickhouse::Client, ClickHouseSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::default().with_url(std::env::var("CLICKHOUSE_URL")?);
    let sink = ClickHouseSink::new(client, "events")?;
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/clickhouse#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
