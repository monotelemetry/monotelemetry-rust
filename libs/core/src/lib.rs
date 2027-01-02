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

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

pub use scopes::Scope;
pub use scopes::ScopedExt;

pub mod dispatch;

/// Body and source fields, and the values they contain.
pub mod event {
    pub use crate::record::Body;
    pub use crate::record::Source;
    pub use crate::value::Array;
    pub use crate::value::Number;
    pub use crate::value::Object;
    pub use crate::value::Text;
    pub use crate::value::Value;
}

/// Bindings, guards and scoped futures.
pub mod scope {
    pub use scopes::Binding;
    #[doc(no_inline)]
    pub use scopes::ScopeGuard;
    pub use scopes::Scoped;
}

mod context;
pub use self::context::Context;

mod record;
pub use self::record::Event;

mod value;
