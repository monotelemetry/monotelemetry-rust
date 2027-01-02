# monotelemetry-postgres

Write events in batches through a SQLx PostgreSQL pool.

Use Rust 1.94 or later. Set `DATABASE_URL` to a PostgreSQL connection URL for a role that can create tables and insert rows. Keep the Tokio runtime and pool alive through shutdown. The sink creates `events` if it’s missing.

```sh
cargo add monotelemetry
cargo add monotelemetry-postgres --features tls-rustls-aws-lc-rs
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry::{Context, Scope};
use monotelemetry_postgres::{sqlx::PgPool, PostgresSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let sink = PostgresSink::builder(pool.clone(), "events")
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
    pool.close().await;
    Ok(())
}
```

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/postgresql#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
