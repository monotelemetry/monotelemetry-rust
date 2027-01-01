# monotelemetry-batch

Deliver events to a custom destination in batches on a worker thread. For supported databases, use the [ready-made sinks](https://monotelemetry.io/docs/sdk/rust#database-sinks).

```sh
cargo add monotelemetry monotelemetry-batch
cargo add tokio --features macros,rt
```

Pass a synchronous writer to `Batch::new`. When the bounded queue fills, the sink drops new events and reports the failure on standard error.

```rust
use monotelemetry_batch::Batch;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let output = Batch::new("Console", |events| {
        for event in events {
            println!("{}", event.name);
        }
        Ok(())
    })?;
    monotelemetry::init("uploads", output.clone())?;
    monotelemetry::event!("file.uploaded", size_bytes = 4096);
    output.shutdown().await;
    Ok(())
}
```

A failed batch produces a diagnostic. Handle any safe retries inside the writer. See [event delivery](https://monotelemetry.io/docs/event-delivery).
