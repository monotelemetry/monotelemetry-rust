# monotelemetry-bigquery

Stream event batches to BigQuery.

[Create the events table](https://monotelemetry.io/docs/bigquery#create-the-table) before running this example. Set `BIGQUERY_TABLE` to `project.dataset.events` and configure Google Application Default Credentials for streaming inserts.

```sh
cargo add monotelemetry monotelemetry-bigquery
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry_bigquery::BigQuerySink;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let table = std::env::var("BIGQUERY_TABLE")?;
    let sink = BigQuerySink::new(&table)?;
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/bigquery#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
