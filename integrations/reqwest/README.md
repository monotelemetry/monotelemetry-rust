# monotelemetry-reqwest

Forward W3C Baggage and incoming Trace Context on requests to trusted services. Use a separate client for destinations that should never receive those fields.

```sh
cargo add monotelemetry-reqwest reqwest@0.13
```

```rust
use monotelemetry_reqwest::propagate;

async fn upload_status() -> Result<reqwest::StatusCode, Box<dyn std::error::Error>> {
    let client = propagate(reqwest::Client::builder()).build()?;
    let response = client.get("https://files.internal/uploads").send().await?;
    Ok(response.status())
}
```

Replace `files.internal` with your trusted service. The middleware reads the active scope when the request runs. The client follows only same-origin redirects. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#poem-reqwest-propagation) for a complete integration.
