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

#![forbid(unsafe_code)]

pub use monotelemetry_core::*;

#[doc(hidden)]
pub mod __private {
    pub use monotelemetry_core::__private::*;
    pub use monotelemetry_macros::__fields;
}

mod builtin;
pub use self::builtin::FilterSink;
pub use self::builtin::MapSink;
pub use self::builtin::TerminalSink;

mod macros;

pub fn init(service: &str, sink: impl Sink) -> Result<Emitter, SetGlobalEmitterError> {
    let emitter = Emitter::builder()
        .source("service", service)
        .sink(sink)
        .build();
    emitter.install()?;
    Ok(emitter)
}
