# monotelemetry-snowflake

Insert event batches using the Snowflake SQL API.

[Create the events table](https://monotelemetry.io/docs/snowflake#create-the-table) before running this example. Set the five `SNOWFLAKE_` environment variables below. Use your account’s HTTPS origin as the endpoint and supply the token without a `Bearer` prefix.

```sh
cargo add monotelemetry monotelemetry-snowflake
cargo add tokio --features macros,rt
```

```rust,no_run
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
    let sink = SnowflakeSink::new(config)?;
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

Run `cargo run` and [verify delivery](https://monotelemetry.io/docs/snowflake#verify-both-events). Both events carry `project_id="P7"` and `file_id="F42"`. Shutdown waits for pending write attempts. Delivery failures go to standard error.
