# monotelemetry-bigquery

Stream event batches to BigQuery.

Set `BIGQUERY_TABLE` to `project.dataset.events` in an existing dataset. Configure Google Application Default Credentials for table creation and streaming inserts. The sink creates `events` if it’s missing.

```sh
cargo add monotelemetry monotelemetry-bigquery
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry::{Context, Scope};
use monotelemetry_bigquery::BigQuerySink;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let table = std::env::var("BIGQUERY_TABLE")?;
    let sink = BigQuerySink::builder(&table)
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/bigquery#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
