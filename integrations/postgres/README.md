# monotelemetry-postgres

Write events in batches through a SQLx PostgreSQL pool.

[Create the events table](https://monotelemetry.io/docs/postgresql#create-the-table) before running this example. Use Rust 1.94 or later and set `DATABASE_URL` to a PostgreSQL connection URL. Create the sink inside a Tokio runtime and keep the runtime and pool alive through shutdown.

```sh
cargo add monotelemetry
cargo add monotelemetry-postgres --features tls-rustls-aws-lc-rs
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry_postgres::{sqlx::PgPool, PostgresSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let sink = PostgresSink::new(pool.clone(), "events")?;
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
    pool.close().await;
    Ok(())
}
```

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/postgresql#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
