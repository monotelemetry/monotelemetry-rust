# monotelemetry-tower

Carry W3C Baggage and Trace Context through Tower services, including Axum and tonic. Enable extraction on trusted routes and injection on trusted clients independently.

```sh
cargo add monotelemetry-tower tower
```

```rust
use monotelemetry_tower::propagate;
use tower::ServiceBuilder;

let inbound = ServiceBuilder::new().layer(propagate().server_layer());
let outbound = ServiceBuilder::new().layer(propagate().client_layer());
```

Place the client layer before any queue or task boundary so it can read the caller’s scope. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#tower-axum-and-reqwest) for a complete integration.
