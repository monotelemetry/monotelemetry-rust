# Repository Guidelines

This document is the single source of truth for workspace structure, development commands, Rust style, documentation contracts, testing, and pull request conventions for both human contributors and coding agents. Keep documented workflows synchronized with structural changes, and run `cargo x lint`, `cargo x check`, and `cargo x test` before submitting work.

## Workspace Layout

| Directory              | Package(s)                      | Purpose                                                                                                                                                                    |
| :--------------------- | :------------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `libs/monotelemetry`   | `monotelemetry`                 | Core library: `Emitter`, `Scope`, `Event`, `Fields`, `Value`, `Sink`, built-in sinks, and `event!`.                                                                        |
| `libs/macros`          | `monotelemetry-macros`          | Zero-dependency procedural macro field parser backing `monotelemetry::event!`.                                                                                             |
| `libs/batch`           | `monotelemetry-batch`           | Shared worker for batched database sinks.                                                                                                                                  |
| `integrations/*`       | `monotelemetry-*`               | Ecosystem bridges (`log`, `tracing`), W3C propagation (`propagation`) and sinks (`bigquery`, `clickhouse`, `duckdb`, `opentelemetry`, `postgres`, `scopedb`, `snowflake`). |
| `examples`             | `examples`                      | Runnable end-to-end scenarios and HTTP, gRPC, Actix, and OTLP integration tests (`publish = false`).                                                                       |
| `xtask`                | `x`                             | Workspace automation entrypoint exposed via the `cargo x` alias in `.cargo/config.toml`.                                                                                   |

## Workflows

Use `cargo x` as the single entrypoint for repository checks and automation:

```shell
cargo x build              # Compile all workspace packages and targets with all features
cargo x check              # Check workspace packages across feature matrices with -Dwarnings
cargo x test               # Run per-package --no-default-features tests, --all-features tests, and examples
cargo x lint               # Run nightly clippy, rustfmt, taplo, typos, hawkeye, and docsrs rustdoc checks
cargo x lint --fix         # Automatically apply clippy, rustfmt, taplo, and hawkeye fixes
```

`cargo x lint` and `cargo x check` require a `nightly` toolchain with `rustfmt` and `clippy`. CI also runs tests on both `stable` and the workspace MSRV (`rust-version` in `Cargo.toml`) across Linux, macOS, and Windows, with PostgreSQL tested separately at its own MSRV. CI runs Miri on `monotelemetry` and `monotelemetry-propagation`.

```shell
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --locked -p monotelemetry --all-features
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --locked -p monotelemetry-propagation --all-features
```

Declare workspace and external crate dependencies in root `Cargo.toml` with three-component caret requirements (`"X.Y.Z"`, avoiding two-component shorthands or exact `=` pins). Raise external dependency floors in `[workspace.dependencies]` only when a crate requires a new upstream API, bug fix, or security fix; routine updates refresh `Cargo.lock` only (`.github/dependabot.yml` sets `versioning-strategy: increase-if-necessary`).

## Rust Style

- **Safety and lints**: Every library crate forbids unsafe code (`#![forbid(unsafe_code)]`) and inherits `[workspace.lints]` from root `Cargo.toml` (`allow_attributes = "deny"`, `dbg_macro = "deny"`, `unused_must_use = "deny"`). Use `#[expect(..., reason = "...")]` instead of `#[allow(...)]`.
- **Modules and imports**: Order module headers as inner `#![...]` attributes (`#![cfg_attr(docsrs, feature(doc_cfg))]` on feature-gated crates, `#![forbid(unsafe_code)]`), `//!` crate or module docs, `use` imports (`group_imports = "StdExternalCrate"`, `imports_granularity = "Item"`), `mod` declarations, and items. Group `mod` declarations with blank lines between `pub mod`, private `mod` with immediate `pub use self::...;` re-exports, and implementation-only private `mod` (`#[cfg(test)]` last), sorted alphabetically within each group. Never spell `crate::...`, `super::...`, or `self::...` inline inside expressions or type signatures; import intra-crate items at the module top via `use crate::...;` and reserve `use super::*;` for `#[cfg(test)]` modules.
- **Visibility**: Keep items private by default, use plain `pub` inside private module trees, and use `pub(crate)` for crate-internal items reachable across modules. Avoid `pub(super)` and `pub(in ...)`, and do not widen visibility solely for tests.
- **Types, traits, and errors**: Name types and methods by concrete role (`new`, `Default` when parameterless, `with_*` for immutable derivations or alternative inputs, `*Builder` for multi-step setup). Reserve `#[must_use = "..."]` for immutable context/scope values (`Baggage`, `Scope`), RAII guards (`ScopeGuard`), background task handles, and middleware constructors whose omission breaks propagation. Return `Result<_, Error>` or `io::Result<_>` for operational setup, flush, and shutdown failures without panicking on external I/O or malformed wire inputs.
- **Re-entrancy suppression**: Sinks, bridges, and background export workers that invoke external I/O clients or formatters which might themselves emit `log`, `tracing`, or MonoTelemetry records must wrap those sections in `Scope::suppress(|| ...)` to prevent recursive telemetry loops.

## Documentation

- Keep each Markdown prose paragraph and list item on a single source line, use `- ` for unordered lists, use repository-relative links for intra-repository references, and format Markdown tables with aligned columns and left-aligned delimiters (`| :--- |`).
- Document caller-observable contracts in rustdoc (`//!` and `///`) without leaking incidental implementation details, and ensure all workspace crates build cleanly under `RUSTDOCFLAGS="-D warnings --cfg docsrs"`.
- Reserve `//` code comments for non-obvious invariants, protocol quirks, or concurrency constraints rather than restating the code.
- Ensure all `.rs`, `.toml`, `.yaml`, and `.yml` files carry the Apache-2.0 license header checked by `hawkeye` (`licenserc.toml`).

## Testing

- Exercise observable behavior boundaries over public APIs in crate `tests/` suites and cross-crate scenarios in `examples/tests/`, keeping `#[cfg(test)]` unit tests next to private helpers only for invariants unreachable through public APIs.
- Every test should guard a concrete behavioral contract, wire-format edge case, or regression without mirroring literals, trivial control flow, or non-contract `Debug` formatting.
- Coordinate concurrent and asynchronous tests deterministically (channels, barriers, `tokio::time::pause` where applicable) rather than relying on wall-clock sleeps, and gate external database live tests behind explicit environment variables.

## Pull Requests

- Sign off and GPG-sign every Git commit (`git commit -s -S`).
- Format commit subjects and pull request titles using Conventional Commits (`<type>[optional scope]: <description>`) matching `.github/semantic.yml`.
- Keep pull request descriptions concise and self-contained, summarizing the problem and solution from first principles without local paths or discarded intermediate designs.
