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

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Block;
use syn::Expr;
use syn::FnArg;
use syn::Ident;
use syn::ItemFn;
use syn::Pat;
use syn::Result;
use syn::ReturnType;
use syn::Signature;
use syn::Stmt;
use syn::Token;
use syn::Type;
use syn::TypeParamBound;
use syn::parse;
use syn::parse::ParseStream;
use syn::parse::Parser;
use syn::parse_quote;
use syn::visit_mut::VisitMut;
use syn::visit_mut::visit_block_mut;
use syn::visit_mut::visit_pat_ident_mut;
use syn::visit_mut::visit_type_mut;

use crate::key;
use crate::sdk;

pub fn expand(
    fields: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> Result<TokenStream> {
    let sdk = sdk();
    let bindings = |input: ParseStream| -> Result<TokenStream> {
        let mut scope = quote!(#sdk::Scope::current());
        while !input.is_empty() {
            let (name, shorthand) = key(input)?;
            let value = match shorthand {
                Some(expr) => expr,
                None => {
                    input.parse::<Token![=]>()?;
                    input.parse()?
                }
            };
            scope = quote!(#scope.with(#name, &(#value)));
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(scope)
    };
    let bindings = bindings.parse(fields)?;
    let mut function: ItemFn = parse(item)?;
    let local = Ident::new("__monotelemetry_scope", Span::mixed_site());
    if function.sig.asyncness.is_some() {
        let body = &mut function.block;
        if let ReturnType::Type(_, output) = &function.sig.output
            && !matches!(**output, Type::Never(_))
        {
            let mut ty = output.clone();
            InferOpaqueTypes.visit_type_mut(&mut ty);
            body.stmts.insert(0, parse_quote! {
                if let ::core::option::Option::Some(result) = ::core::option::Option::<#ty>::None {
                    return result;
                }
            });
        }
        *body = parse_quote!({
            let #local = #bindings;
            #sdk::ScopedExt::in_scope(async move #body, #local).await
        });
    } else if let Some(body) = async_trait_body(&function.sig, &mut function.block) {
        let mut params = TraitParams::default();
        for input in &function.sig.inputs {
            if let FnArg::Typed(arg) = input
                && let Pat::Ident(name) = &*arg.pat
                && !matches!(*arg.ty, Type::Reference(_))
            {
                params.args.push(&name.ident);
            }
        }
        params.visit_block_mut(body);
        let params = params.bindings;
        *body = parse_quote!({
            let #local = {
                #(#params)*
                #bindings
            };
            #sdk::ScopedExt::in_scope(async move #body, #local).await
        });
    } else if returns_future(&function.sig.output) {
        let body = &function.block;
        let guard = Ident::new("__monotelemetry_guard", Span::mixed_site());
        function.block = parse_quote!({
            let #local = #bindings;
            let #guard = #local.enter();
            #sdk::ScopedExt::in_scope((move || #body)(), #local)
        });
    } else {
        function
            .block
            .stmts
            .insert(0, parse_quote!(let #local = #bindings.enter();));
    }
    Ok(quote!(#function))
}

struct InferOpaqueTypes;

impl VisitMut for InferOpaqueTypes {
    fn visit_type_mut(&mut self, ty: &mut Type) {
        match ty {
            Type::ImplTrait(_) => *ty = parse_quote!(_),
            _ => visit_type_mut(self, ty),
        }
    }
}

fn returns_future(output: &ReturnType) -> bool {
    let ReturnType::Type(_, ty) = output else {
        return false;
    };
    let Type::ImplTrait(ty) = &**ty else {
        return false;
    };
    ty.bounds.iter().any(|bound| {
        let TypeParamBound::Trait(bound) = bound else {
            return false;
        };
        bound
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "Future")
    })
}

#[derive(Default)]
struct TraitParams<'a> {
    args: Vec<&'a Ident>,
    bindings: Vec<TokenStream>,
}

impl VisitMut for TraitParams<'_> {
    fn visit_item_mut(&mut self, _: &mut syn::Item) {}

    fn visit_block_mut(&mut self, block: &mut Block) {
        if self.args.is_empty() {
            return;
        }
        let mut uses = Vec::new();
        for (index, stmt) in block.stmts.iter().enumerate() {
            let Stmt::Local(local) = stmt else { continue };
            let Some(init) = &local.init else { continue };
            let arg = match (&local.pat, &*init.expr) {
                (Pat::Ident(id), Expr::Path(path)) if path.path.is_ident(&id.ident) => path,
                (_, Expr::Block(block)) => {
                    let [Stmt::Local(_), Stmt::Expr(Expr::Path(path), None)] =
                        &block.block.stmts[..]
                    else {
                        continue;
                    };
                    path
                }
                _ => continue,
            };
            let Some(pos) = self.args.iter().position(|name| arg.path.is_ident(*name)) else {
                continue;
            };
            self.args.swap_remove(pos);
            let mut pat = local.pat.clone();
            let mut borrowed = BorrowPattern(Vec::new());
            borrowed.visit_pat_mut(&mut pat);
            let names = borrowed.0;
            let attrs = &local.attrs;
            let used: Stmt = parse_quote!(#(#attrs)* let _ = (#(&#names,)*););
            if matches!(&*init.expr, Expr::Block(_)) {
                self.bindings
                    .push(quote!(#(#attrs)* let #pat = &#arg; #used));
            }
            uses.push((index, used));
        }
        for (index, used) in uses.into_iter().rev() {
            block.stmts.insert(index + 1, used);
        }
        if !self.args.is_empty() {
            visit_block_mut(self, block);
        }
    }
}

struct BorrowPattern(Vec<Ident>);

impl VisitMut for BorrowPattern {
    fn visit_pat_ident_mut(&mut self, pat: &mut syn::PatIdent) {
        self.0.push(pat.ident.clone());
        pat.by_ref = None;
        pat.mutability = None;
        visit_pat_ident_mut(self, pat);
    }
}

fn async_trait_body<'a>(sig: &Signature, body: &'a mut Block) -> Option<&'a mut Block> {
    if !sig
        .generics
        .lifetimes()
        .any(|p| p.lifetime.ident == "async_trait")
    {
        return None;
    }
    let Stmt::Expr(Expr::Call(call), None) = body.stmts.last_mut()? else {
        return None;
    };
    let Expr::Path(callee) = &*call.func else {
        return None;
    };
    let mut path = callee.path.segments.iter().rev();
    if call.args.len() != 1 || path.next()?.ident != "pin" || path.next()?.ident != "Box" {
        return None;
    }
    let inner = &mut call.args[0];
    if matches!(inner, Expr::Block(_)) {
        *inner = parse_quote!(async move { (#inner).await });
    }
    match inner {
        Expr::Async(expr) => Some(&mut expr.block),
        _ => None,
    }
}
