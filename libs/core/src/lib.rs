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

pub use scopes::ScopeGuard;
pub use scopes::Scoped;
pub use scopes::ScopedExt;
pub use tracecontext::TraceContext;

#[doc(hidden)]
pub mod __private {
    pub use crate::emitter::Dispatch;
    pub use crate::emitter::EmitterHandle;
    pub use crate::emitter::PendingEvent;
    pub use crate::event::estimated_size;
    pub use crate::scope::current_or_parent;
}

mod context;
pub use self::context::Context;

mod emitter;
pub use self::emitter::SetGlobalEmitterError;

mod event;
pub use self::event::Body;
pub use self::event::Event;
pub use self::event::Source;

mod scope;
pub use self::scope::Scope;

mod value;
pub use self::value::ArrayRef;
pub use self::value::NumberRef;
pub use self::value::ObjectRef;
pub use self::value::StrRef;
pub use self::value::ValueRef;
