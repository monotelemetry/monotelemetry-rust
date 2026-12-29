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
use proc_macro2::TokenTree;
use quote::format_ident;
use quote::quote;
use syn::Expr;
use syn::Ident;
use syn::LitStr;
use syn::Result;
use syn::Token;
use syn::braced;
use syn::bracketed;
use syn::parse::ParseStream;
use syn::parse::discouraged::Speculative;
use syn::token;

use crate::key;
use crate::sdk;

mod kw {
    syn::custom_keyword!(name);
}

pub fn parse(input: ParseStream) -> Result<TokenStream> {
    let sdk = sdk();
    let scope = Ident::new("__monotelemetry_scope", Span::mixed_site());
    let pending = Ident::new("__monotelemetry_pending", Span::mixed_site());
    let emitter = Ident::new("__monotelemetry_emitter", Span::mixed_site());
    let named = input.peek(kw::name) && input.peek2(Token![:]) && !input.peek2(Token![::]);
    let explicit = if input.peek(LitStr) || named {
        None
    } else {
        let expr: Expr = input.parse()?;
        input.parse::<Token![,]>()?;
        Some(expr)
    };
    if !input.peek(LitStr) {
        input.parse::<kw::name>()?;
        input.parse::<Token![:]>()?;
    }
    let name: Expr = input.parse()?;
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
    let mut fields = Fields {
        sdk: &sdk,
        names: Vec::new(),
        args: Vec::new(),
    };
    let body = fields.object(input, true)?;
    let Fields { names, args, .. } = fields;
    Ok(quote! {{
        #bind
        let #scope = #sdk::Scope::current();
        if let ::core::option::Option::Some(#pending) = #prepare {
            match (#( &(#args), )*) {
                ( #(#names,)* ) => #sdk::__private::emit_static(
                    #pending,
                    &[::core::module_path!(), ::core::concat!(::core::file!(), ":", ::core::line!())],
                    #body,
                ),
            }
        }
    }})
}

struct Fields<'a> {
    sdk: &'a TokenStream,
    names: Vec<Ident>,
    args: Vec<Expr>,
}

impl Fields<'_> {
    fn object(&mut self, input: ParseStream, root: bool) -> Result<TokenStream> {
        let mut fields = Vec::new();
        while !input.is_empty() {
            let (name, shorthand) = key(input)?;
            let value = if let Some(expr) = shorthand {
                self.leaf(expr)
            } else {
                if root {
                    input.parse::<Token![=]>()?;
                } else {
                    input.parse::<Token![:]>()?;
                }
                self.value(input)?
            };
            fields.push((name.value(), quote!((#name, #value))));
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        let mut keys = HashSet::new();
        let mut kept = Vec::new();
        for (name, field) in fields.into_iter().rev() {
            if keys.insert(name) {
                kept.push(field);
            }
        }
        kept.reverse();
        Ok(quote!(&[#(#kept),*]))
    }

    fn value(&mut self, input: ParseStream) -> Result<TokenStream> {
        let sdk = self.sdk;
        if input.peek(token::Brace) {
            let fork = input.fork();
            let inner;
            braced!(inner in fork);
            if (fork.is_empty() || fork.peek(Token![,]))
                && (inner.is_empty()
                    || inner.peek2(Token![:]) && !inner.peek2(Token![::])
                    || inner.peek2(Token![,]))
            {
                let fields = self.object(&inner, false)?;
                input.advance_to(&fork);
                return Ok(quote!(#sdk::Value::Object(#fields)));
            }
        } else if input.peek(token::Bracket) {
            let fork = input.fork();
            let inner;
            bracketed!(inner in fork);
            if (fork.is_empty() || fork.peek(Token![,]))
                && !inner
                    .fork()
                    .parse::<TokenStream>()?
                    .into_iter()
                    .any(|t| matches!(t, TokenTree::Punct(p) if p.as_char() == ';'))
            {
                let mut values = Vec::new();
                while !inner.is_empty() {
                    values.push(self.value(&inner)?);
                    if !inner.is_empty() {
                        inner.parse::<Token![,]>()?;
                    }
                }
                input.advance_to(&fork);
                return Ok(quote!(#sdk::Value::Array(&[#(#values),*])));
            }
        }
        Ok(self.leaf(input.parse()?))
    }

    fn leaf(&mut self, expr: Expr) -> TokenStream {
        let sdk = self.sdk;
        let name = format_ident!(
            "__monotelemetry_field_{}",
            self.names.len(),
            span = Span::mixed_site()
        );
        self.names.push(name.clone());
        self.args.push(expr);
        quote!({
            use #sdk::__private::ToValue as _;
            (&&#sdk::__private::Wrap(#name)).to_value()
        })
    }
}
