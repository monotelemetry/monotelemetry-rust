# monotelemetry-poem

Extract W3C Baggage and Trace Context for requests to a trusted Poem endpoint. Each request gets a separate scope.

```sh
cargo add monotelemetry-poem poem
```

```rust
use monotelemetry_poem::propagate;
use poem::{EndpointExt, Route};

let internal = Route::new().with(propagate());
```

Apply the middleware only to routes whose callers may supply context. See the [Rust guide](https://monotelemetry.io/docs/sdk/rust#poem-reqwest-propagation) for a complete integration.
