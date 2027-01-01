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
    let pending = Ident::new("__monotelemetry_pending", Span::mixed_site());
    let source = Ident::new("__monotelemetry_source", Span::mixed_site());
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
    let emitter = Ident::new("__monotelemetry_emitter", Span::mixed_site());
    let select = match explicit {
        Some(expr) => quote!(::core::option::Option::Some(#sdk::Emitter::clone(&(#expr)))),
        None => quote!(::core::option::Option::None),
    };
    if !input.is_empty() {
        input.parse::<Token![,]>()?;
    }
    let fields = parse_fields(input)?;
    let inputs = Ident::new("__monotelemetry_fields", Span::mixed_site());
    let static_value = |text: TokenStream| quote!(#sdk::event::Value::String(#sdk::event::Text::from_static(#text)));
    let mut args = Vec::new();
    let mut seen = HashSet::new();
    let mut body = Vec::new();
    for (index, (name, expr)) in fields.iter().enumerate().rev() {
        if !seen.insert(name.value()) {
            args.push(quote!({ let _ = &(#expr); }));
            continue;
        }
        let index = Index::from(index);
        if matches!(
            expr,
            Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(_),
                ..
            })
        ) {
            args.push(quote!(#expr));
            let value = static_value(quote!(#inputs.#index));
            body.push(quote!((#name, #value)));
        } else {
            args.push(quote!(&(#expr)));
            body.push(quote!((#name, #sdk::event::capture(#inputs.#index))));
        }
    }
    args.reverse();
    body.reverse();
    let component = static_value(quote!(::core::module_path!()));
    let location = static_value(quote!(::core::concat!(
        ::core::file!(),
        ":",
        ::core::line!()
    )));
    Ok(quote! {{
        let #emitter = #select;
        if let ::core::option::Option::Some(#pending) = #sdk::__prepare(#name, #emitter) {
            match (#(#args,)*) {
                #inputs => #pending.emit(|#source, _| {
                    if !#source.contains_key("component") {
                        #source.insert("component", #component);
                    }
                    if !#source.contains_key("code_location") {
                        #source.insert("code_location", #location);
                    }
                    #sdk::event::Body::__from_unique([#(#body),*])
                }),
            }
        }
    }})
}
