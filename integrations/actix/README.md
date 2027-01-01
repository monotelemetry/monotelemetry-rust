# monotelemetry-actix

Give each trusted Actix Web request its own scope with W3C Baggage and Trace Context. Use Rust 1.95 or later.

```sh
cargo add monotelemetry-actix actix-web
```

```rust
use actix_web::App;
use monotelemetry_actix::server;

let internal = App::new().wrap(server());
```

Enable the `awc` feature for outgoing propagation. Build each client inside its worker with `monotelemetry_actix::client()`. Automatic redirects are disabled. To configure your own client, use `awc::Client::builder().disable_redirects().wrap(monotelemetry_actix::ClientPropagation::default()).finish()`. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#actix-web-and-awc) for a complete integration.
