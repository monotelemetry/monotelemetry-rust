// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use proc_macro::TokenStream;
use proc_macro_crate::FoundCrate;
use proc_macro_crate::crate_name;
use proc_macro2::Span;
use quote::quote;
use syn::Expr;
use syn::Ident;
use syn::LitStr;
use syn::Result;
use syn::Token;
use syn::ext::IdentExt;
use syn::parse::ParseStream;
use syn::parse_macro_input;
use syn::parse2;
use syn::punctuated::Punctuated;

mod event;
mod scope;

fn sdk() -> proc_macro2::TokenStream {
    if let Ok(FoundCrate::Name(name)) = crate_name("monotelemetry") {
        let ident = Ident::new(&name, Span::call_site());
        return quote!(::#ident);
    }
    quote!(::monotelemetry)
}

fn parse_fields(input: ParseStream) -> Result<Punctuated<(LitStr, Expr), Token![,]>> {
    input.parse_terminated(
        |input| {
            let key = if input.peek(LitStr) {
                input.parse()?
            } else {
                let ident = input.call(Ident::parse_any)?;
                let key = LitStr::new(&ident.unraw().to_string(), ident.span());
                if input.is_empty() || input.peek(Token![,]) {
                    return Ok((key, parse2(quote!(#ident))?));
                }
                key
            };
            input.parse::<Token![=]>()?;
            Ok((key, input.parse()?))
        },
        Token![,],
    )
}

/// Records an event with the current context and call site.
///
/// The event name must be a string literal.
///
/// Body fields accept `key = value`, a variable
/// shorthand, or a quoted key. Values are Rust expressions that implement
/// `serde::Serialize`. Each expression is evaluated once in source order. Only the
/// last value of a repeated key is recorded.
///
/// Fields are borrowed during capture. Each event owns the resulting values.
///
/// Pass an `Emitter` or `&Emitter` before the name to route just this event.
/// The call borrows the emitter and keeps the current IDs. Without an explicit
/// emitter, the local emitter takes precedence over the process default.
/// If no emitter is available or every sink rejects
/// the name, body expressions are skipped. Keep side effects outside the macro.
///
/// ```rust
/// use monotelemetry::Context;
/// use monotelemetry::Emitter;
/// use monotelemetry::Scope;
/// use monotelemetry::event;
/// use monotelemetry::sink::TerminalSink;
///
/// monotelemetry::init("uploads", TerminalSink::new())?;
/// let _file = Scope::bind(Context::current().with("file_id", "F42"));
/// let size_bytes = 4096;
/// event!("file.uploaded", size_bytes, content_type = "pdf", pages = 3);
///
/// let indexer = Emitter::builder().sink(TerminalSink::new()).build();
/// event!(indexer, "file.indexed", "index.tags" = ["pdf", "public"]);
/// let err = std::io::Error::other("disk full");
/// event!(&indexer, "file.failed", error = format_args!("{err}"));
/// # Ok::<(), monotelemetry::emitter::SetGlobalEmitterError>(())
/// ```
#[proc_macro]
pub fn event(input: TokenStream) -> TokenStream {
    parse_macro_input!(input with event::parse).into()
}

/// Binds context fields to a function and restores the caller's scope on exit.
///
/// Use parameter names or `key = expression`. Values are borrowed and formatted
/// with `Display`. Later fields shadow earlier ones. An async function inherits
/// the context when first polled. A function returning `impl Future` captures
/// the shared fields at invocation and carries them into the returned future.
/// The emitter and other scope bindings follow the caller at each poll.
///
/// On an `async_trait` implementation, annotate the method. Put `#[scope]`
/// closest to the method to include records from enclosing instrumentation.
///
/// ```rust
/// use monotelemetry::sink::TerminalSink;
///
/// #[monotelemetry::scope(project_id, file_id = id)]
/// fn index(project_id: &str, id: u64) {
///     monotelemetry::event!("file.indexed", pages = 3);
/// }
///
/// monotelemetry::init("indexer", TerminalSink::new())?;
/// index("P7", 42);
/// # Ok::<(), monotelemetry::emitter::SetGlobalEmitterError>(())
/// ```
#[proc_macro_attribute]
pub fn scope(fields: TokenStream, item: TokenStream) -> TokenStream {
    scope::expand(fields, item)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
