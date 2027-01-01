# Repository Guidelines

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

Keep documented workflows synchronized with structural changes, and run `cargo x lint`, `cargo x check`, and `cargo x test` before submitting work.

## Workspace Layout

| Directory            | Package(s)             | Purpose                                                                                              |
| :------------------- | :--------------------- | :--------------------------------------------------------------------------------------------------- |
| `libs/monotelemetry` | `monotelemetry`        | Application facade, emitter builder, sink contract, delivery and macro re-exports.                   |
| `libs/core`          | `monotelemetry-core`   | Shared event model, scope keys, dispatch and process default.                                        |
| `libs/value`         | `monotelemetry-value`  | Owned event values and optional Serde capture.                                                       |
| `libs/macros`        | `monotelemetry-macros` | Procedural macros for `event!` and `#[scope]`.                                                       |
| `libs/batch`         | `monotelemetry-batch`  | Shared worker for batched database sinks.                                                            |
| `integrations/*`     | `monotelemetry-*`      | Trace Context sink, log and tracing bridges, database sinks and OpenTelemetry export.              |
| `examples`           | `examples`             | Runnable end-to-end scenarios and HTTP, gRPC, Actix, and OTLP integration tests (`publish = false`). |
| `xtask`              | `x`                    | Workspace automation entrypoint exposed via the `cargo x` alias in `.cargo/config.toml`.             |

## Workflows

Use `cargo x` as the single entrypoint for repository checks and automation:

```shell
cargo x build              # Compile all workspace packages and targets with all features
cargo x check              # Check workspace packages across feature matrices with -Dwarnings
cargo x test               # Run per-package --no-default-features tests, --all-features tests, and examples
cargo x lint               # Run nightly clippy, rustfmt, taplo, typos, hawkeye, and docsrs rustdoc checks
cargo x lint --fix         # Automatically apply clippy, rustfmt, taplo, and hawkeye fixes
```

`cargo x lint` and `cargo x check` require a `nightly` toolchain with `rustfmt` and `clippy`. CI tests Linux and Windows on both `stable` and the workspace MSRV (`rust-version` in `Cargo.toml`). PostgreSQL, Actix and the framework examples use their own MSRVs. CI runs Miri on `monotelemetry`, `monotelemetry-core` and `monotelemetry-value`.

```shell
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --locked -p monotelemetry --all-features
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --locked -p monotelemetry-core --all-features
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --locked -p monotelemetry-value --all-features
```

Declare workspace and external crate dependencies in root `Cargo.toml` with three-component caret requirements (`"X.Y.Z"`, avoiding two-component shorthands or exact `=` pins). For routine updates, refresh `Cargo.lock` only. The `lockfile-only` setting in [.github/dependabot.yml](.github/dependabot.yml) keeps workspace requirements stable.

## Crate boundaries

- Treat every interface used across crates as a compatibility commitment. For ordinary callers, document and support the public API or move the implementation behind an existing boundary. Reserve `#[doc(hidden)]` for implementation details that macro expansions must access from downstream crates.
- Design `monotelemetry` for application developers. Keep helpers used only by adapters in the integrations that need them. Share an implementation across integrations when duplicating the behavior would risk incompatible results.
- Reserve `monotelemetry-core` for thread-local state, scope keys, process defaults and the types and interfaces whose identity must stay compatible across crates. When changing a cross-crate interface, including a hidden re-export, check the consumer’s `cargo tree -d` for multiple versions that could split type identity or bindings.
- Choose one public path per type within the facade. Keep common entry points at the root and group related APIs in public modules. Use re-exports to expose the chosen path without also publishing the implementation module.
- Run `cargo tree -e normal` in each affected crate. Check that optional integrations bring in only the dependencies they use.

## Scope lifetimes

- Bind a future’s scope for each poll. Drop thread-local guards before yielding to the executor. Verify that a pending or cancelled future leaves the surrounding scope intact.
- A `tracing` span can close on another thread or without ever being entered. Resolve it through its original subscriber. Test closing it under an unrelated active span and verify that the surrounding context is restored.

## Rust Style

- **Safety and lints**: Every library crate forbids unsafe code (`#![forbid(unsafe_code)]`) and inherits `[workspace.lints]` from root `Cargo.toml` (`allow_attributes = "deny"`, `dbg_macro = "deny"`, `unused_must_use = "deny"`). Use `#[expect(..., reason = "...")]` instead of `#[allow(...)]`.
- Order **modules and imports** with inner attributes first, then `//!` crate or public module docs, `use` imports, `mod` declarations and items. Use `#![cfg_attr(docsrs, feature(doc_cfg))]` on feature-gated crates. Follow `group_imports = "StdExternalCrate"` and `imports_granularity = "Item"`. Separate public modules, private modules with immediate `pub use self::...;` re-exports and implementation-only modules with blank lines. Sort each group alphabetically. Import intra-crate items at the top via `use crate::...;`. Keep `crate::...`, `super::...` and `self::...` out of expressions and type signatures.
- Keep **visibility** private by default. Use plain `pub` inside private module trees and `pub(crate)` for crate-internal items reachable across modules. Avoid `pub(super)` and `pub(in ...)`.
- **Types, traits, and errors**: Name types and methods by concrete role (`new`, `Default` when parameterless, `with_*` for immutable derivations or alternative inputs, `*Builder` for multi-step setup). Reserve `#[must_use = "..."]` for immutable context/scope values (`Baggage`, `Scope`), RAII guards (`ScopeGuard`), background task handles, and middleware constructors whose omission breaks propagation. Return `Result<_, Error>` or `io::Result<_>` for setup failures. Avoid panics on external I/O errors or malformed wire inputs.
- **Re-entrancy suppression**: Sinks, bridges, and background export workers that invoke external I/O clients or formatters which might themselves emit `log`, `tracing`, or MonoTelemetry records must wrap those sections in `monotelemetry::sink::suppress(|| ...)` to prevent recursive telemetry loops.

## Delivery Diagnostics

Never use `catch_unwind` in the Rust SDK. Let panics propagate, including panics in filters, sinks and drain futures. Handle expected I/O and encoding failures as errors and report them to stderr through the SDK’s rate-limited diagnostics.

## Documentation

- Keep each Markdown prose paragraph and list item on a single source line, use `- ` for unordered lists, use repository-relative links for intra-repository references, and format Markdown tables with aligned columns and left-aligned delimiters (`| :--- |`).
- Use rustdoc (`//!` and `///`) for public documentation. Ensure all workspace crates build cleanly under `RUSTDOCFLAGS="-D warnings --cfg docsrs"`.
- Give every public function, inherent method and trait method a Rust example in its own documentation. Keep `#![deny(missing_docs)]` in each published crate. `cargo x lint` checks for missing examples and `cargo x test` runs doctests. Use `no_run` for examples that require external services.
- Use [licenserc.toml](licenserc.toml) as the source of truth for the Apache-2.0 headers that `hawkeye` checks.

## Testing

- Put single-crate tests in the crate’s `tests/` directory and cross-crate scenarios in `examples/tests/`.
- Every test should guard a concrete behavioral contract, wire-format edge case, or regression without mirroring literals, trivial control flow, or non-contract `Debug` formatting.
- Coordinate concurrent and asynchronous tests deterministically (channels, barriers, `tokio::time::pause` where applicable) rather than relying on wall-clock sleeps, and gate external database live tests behind explicit environment variables.

## Pull Requests

- Sign off and GPG-sign every Git commit (`git commit -s -S`).
- Format commit subjects and pull request titles using Conventional Commits (`<type>[optional scope]: <description>`) matching `.github/semantic.yml`.
- Keep pull request descriptions concise and self-contained, summarizing the problem and solution from first principles without local paths or discarded intermediate designs.
