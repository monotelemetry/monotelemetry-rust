# monotelemetry-tower

Carry W3C Baggage and Trace Context through Tower services, including Axum and tonic. Enable extraction on trusted routes and injection on trusted clients independently.

```sh
cargo add monotelemetry-tower tower
```

```rust
use monotelemetry_tower::{client_layer, server_layer};
use tower::ServiceBuilder;

let inbound = ServiceBuilder::new().layer(server_layer(Default::default()));
let outbound = ServiceBuilder::new().layer(client_layer());
```

Place the client layer before any queue or task boundary so it can read the caller’s scope. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#tower-axum-and-reqwest) for a complete integration.
