# monotelemetry-duckdb

Write events to a DuckDB table in transactions. This example uses an in-memory database.

```sh
cargo add monotelemetry monotelemetry-duckdb
cargo add tokio --features macros,rt
```

```rust
use monotelemetry::{Context, Scope};
use monotelemetry_duckdb::{duckdb::Connection, DuckDBSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Connection::open_in_memory()?;
    let reader = db.try_clone()?;
    let sink = DuckDBSink::builder(db, "events")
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
    let count: i64 = reader.query_row(
        "SELECT count(*) FROM events
         WHERE context.project_id = 'P7' AND context.file_id = 'F42'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, 2);
    Ok(())
}
```

Run `cargo run` to check that both events share the same IDs. The default build downloads the matching native library. For new files, set `storage_compatibility_version` to `v1.5.0` or later to store `VARIANT` values. For a persistent database, see the [DuckDB guide](https://monotelemetry.io/docs/duckdb).
