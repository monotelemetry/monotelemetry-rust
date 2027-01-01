# monotelemetry-reqwest

Forward W3C Baggage and incoming Trace Context on requests to trusted services. Use a separate client for destinations that should never receive those fields.

```sh
cargo add monotelemetry-reqwest reqwest@0.13
```

```rust
use monotelemetry_reqwest::client;

async fn upload_status() -> Result<reqwest::StatusCode, Box<dyn std::error::Error>> {
    let client = client(reqwest::Client::builder())?;
    let response = client.get("https://files.internal/uploads").send().await?;
    Ok(response.status())
}
```

Replace `files.internal` with your trusted service. The middleware reads the active scope when the request runs. The client follows only same-origin redirects. For a custom middleware stack, disable redirects on the underlying client and add `monotelemetry_reqwest::ClientPropagation` after any tracing middleware. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#tower-axum-and-reqwest) for a complete integration.
