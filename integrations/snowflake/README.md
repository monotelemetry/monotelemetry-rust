# monotelemetry-snowflake

Insert event batches using the Snowflake SQL API.

Set the five `SNOWFLAKE_` environment variables below. Use your account’s HTTPS origin and supply the token without a `Bearer` prefix. The default role needs permission to create tables and insert rows. The sink creates `events` if it’s missing.

```sh
cargo add monotelemetry monotelemetry-snowflake
cargo add tokio --features macros,rt
```

```rust,no_run
use monotelemetry::{Context, Scope};
use monotelemetry_snowflake::{SnowflakeConfig, SnowflakeSink};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = SnowflakeConfig {
        endpoint: &std::env::var("SNOWFLAKE_ENDPOINT")?,
        token: &std::env::var("SNOWFLAKE_TOKEN")?,
        warehouse: &std::env::var("SNOWFLAKE_WAREHOUSE")?,
        database: &std::env::var("SNOWFLAKE_DATABASE")?,
        schema: &std::env::var("SNOWFLAKE_SCHEMA")?,
        table: "events",
    };
    let sink = SnowflakeSink::builder(config)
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/snowflake#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.

For long-running services, call `sink.set_token(&fresh_token)?` when your application refreshes its bearer token. All clones use the replacement for subsequent requests.
