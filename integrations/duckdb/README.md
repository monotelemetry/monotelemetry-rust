# monotelemetry-duckdb

Write events to an existing DuckDB table in transactions. This example uses an in-memory database.

```sh
cargo add monotelemetry monotelemetry-duckdb
cargo add tokio --features macros,rt
```

```rust
use monotelemetry_duckdb::{duckdb::Connection, DuckDBSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(
        "CREATE TABLE events (
            time TIMESTAMP_NS, name VARCHAR, body VARIANT, source VARIANT,
            context MAP(VARCHAR, VARCHAR)
        )",
    )?;
    let reader = db.try_clone()?;
    let sink = DuckDBSink::new(db, "events")?;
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

Run `DUCKDB_DOWNLOAD_LIB=1 cargo run` to download the matching native library and check that both events share the same IDs. For a persistent database, see the [DuckDB guide](https://monotelemetry.io/docs/duckdb).
