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

use std::collections::HashSet;

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Error;
use syn::Expr;
use syn::Ident;
use syn::Index;
use syn::LitStr;
use syn::Result;
use syn::Token;
use syn::parse::ParseStream;

use crate::parse_fields;
use crate::sdk;

pub fn parse(input: ParseStream) -> Result<TokenStream> {
    let sdk = sdk();
    let scope = Ident::new("__monotelemetry_scope", Span::mixed_site());
    let pending = Ident::new("__monotelemetry_pending", Span::mixed_site());
    let emitter = Ident::new("__monotelemetry_emitter", Span::mixed_site());
    let explicit = if input.peek(LitStr) {
        None
    } else {
        let expr: Expr = input.parse()?;
        input
            .parse::<Token![,]>()
            .map_err(|_| Error::new_spanned(&expr, "event name must be a string literal"))?;
        Some(expr)
    };
    let name: LitStr = input.parse()?;
    let (bind, prepare) = match explicit {
        Some(expr) => (
            quote!(let #emitter = &(#expr);),
            quote!(#sdk::Emitter::prepare(#emitter, &#scope, #name)),
        ),
        None => (quote!(), quote!(#scope.prepare(#name))),
    };
    if !input.is_empty() {
        input.parse::<Token![,]>()?;
    }
    let fields = parse_fields(input)?;
    let inputs = Ident::new("__monotelemetry_fields", Span::mixed_site());
    let mut args = Vec::new();
    let mut seen = HashSet::new();
    let mut body = Vec::new();
    for (index, (name, expr)) in fields.iter().enumerate().rev() {
        if !seen.insert(name.value()) {
            args.push(quote!({ let _ = &(#expr); }));
            continue;
        }
        args.push(quote!((#expr).__monotelemetry_value()));
        let index = Index::from(index);
        body.push(quote!((::core::convert::Into::into(#name), (#inputs.#index)())));
    }
    args.reverse();
    body.reverse();
    Ok(quote! {{
        #bind
        let #scope = #sdk::Scope::current();
        if let ::core::option::Option::Some(#pending) = #prepare {
            use #sdk::__private::Input as _;
            match (#(#args,)*) {
                #inputs => #pending.emit_static(
                    {
                        static SITE: ::std::sync::LazyLock<[#sdk::event::Value; 2]> =
                            ::std::sync::LazyLock::new(|| [
                                ::core::module_path!().into(),
                                ::core::concat!(::core::file!(), ":", ::core::line!()).into(),
                            ]);
                        &SITE
                    },
                    || [#(#body),*],
                ),
            }
        }
    }})
}
