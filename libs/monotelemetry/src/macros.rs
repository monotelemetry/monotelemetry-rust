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

#[doc(hidden)]
#[macro_export]
macro_rules! __record {
    (@event $prepared:expr, $($fields:tt)*) => {
        if let ::core::option::Option::Some(pending) = $prepared {
            $crate::__private::__fields!(($crate::__record!) (pending) $($fields)*);
        }
    };
    (@value $value:ident) => {{
        use $crate::__private::ToValue as _;
        (&&$crate::__private::Wrap($value)).to_value()
    }};
    (@value { $($key:literal $value:tt)* }) => {
        $crate::Value::Object(&[$(($key, $crate::__record!(@value $value))),*])
    };
    (@value [ $($value:tt)* ]) => {
        $crate::Value::Array(&[$($crate::__record!(@value $value)),*])
    };
    (($pending:ident) [$(($arg:ident $expr:expr))*] { $($key:literal $value:tt)* }) => {
        match ($(&($expr),)*) {
            ($($arg,)*) => $crate::__private::emit_static(
                $pending,
                &[
                    ::core::module_path!(),
                    ::core::concat!(::core::file!(), ":", ::core::line!()),
                ],
                &[$(($key, $crate::__record!(@value $value))),*],
            ),
        }
    };
}

/// Records an event with the current context and call site.
///
/// Use a string literal for the name. Body fields accept `key = value`, a
/// variable shorthand, or a quoted key. Nested objects use `key: value`.
/// Duplicate keys are rejected at compile time.
///
/// An explicit [`Emitter`](crate::Emitter) takes precedence over the local
/// emitter and then the process default. If no emitter is available or every
/// sink rejects the name, body expressions are skipped. Keep side effects
/// outside the macro.
///
/// ```rust
/// use monotelemetry::{Emitter, Scope, TerminalSink, event};
///
/// monotelemetry::init("uploads", TerminalSink::new())?;
/// let _file = Scope::current().with("file_id", "F42").enter();
/// let size_bytes = 4096;
/// event!("file.uploaded", size_bytes, content = { type: "pdf", page_count: 3 });
///
/// let indexer = Emitter::builder().sink(TerminalSink::new()).build();
/// event!(indexer, "file.indexed", "index.tags" = ["pdf", "public"]);
/// # Ok::<(), monotelemetry::SetGlobalEmitterError>(())
/// ```
#[macro_export]
macro_rules! event {
    ($name:literal $(, $($fields:tt)*)?) => {{
        let scope = $crate::Scope::current();
        $crate::__record!(@event scope.prepare($name), $($($fields)*)?);
    }};
    ($emitter:expr, $name:literal $(, $($fields:tt)*)?) => {{
        let emitter = &$emitter;
        let scope = $crate::Scope::current();
        $crate::__record!(@event $crate::Emitter::prepare(emitter, &scope, $name), $($($fields)*)?);
    }};
    ($($args:tt)*) => {
        ::core::compile_error!("event name must be a string literal")
    };
}
