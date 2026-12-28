# monotelemetry-actix

Give each trusted Actix Web request its own scope with W3C Baggage and Trace Context. Use Rust 1.95 or later.

```sh
cargo add monotelemetry-actix actix-web
```

```rust
use actix_web::App;
use monotelemetry_actix::propagate;

let internal = App::new().wrap(propagate());
```

Enable the `awc` feature for outgoing propagation. Build each client inside its worker with `propagate().client()`. Automatic redirects are disabled. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#actix-propagation) for a complete integration.
