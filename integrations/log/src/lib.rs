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

use std::collections::BTreeMap;

use log::Level;
use log::kv;
use monotelemetry_core::__private::warn;
use monotelemetry_core::Fields;
use monotelemetry_core::Scope;
use monotelemetry_core::Value;
use serde_json::Value as JsonValue;

/// Route records from libraries using `log` through the active MonoTelemetry emitter. Each record
/// becomes a `log` event with a message, severity and any structured fields.
///
/// ```rust
/// use monotelemetry_log::Translator;
///
/// monotelemetry::init("uploads", monotelemetry::TerminalSink::new()).unwrap();
/// Translator::new().install().unwrap();
/// log::info!("upload accepted");
/// ```
#[derive(Clone, Copy, Default)]
pub struct Translator;

impl Translator {
    /// Creates a logger without changing the process default.
    ///
    /// ```rust
    /// let translator = monotelemetry_log::Translator::new();
    /// let logger: &dyn log::Log = &translator;
    /// ```
    pub const fn new() -> Self {
        Self
    }

    /// Installs the global logger and sets the runtime level filter to `Trace`. Returns an error if
    /// a logger is already installed.
    ///
    /// ```rust
    /// monotelemetry::init("uploads", monotelemetry::TerminalSink::new()).unwrap();
    /// monotelemetry_log::Translator::new().install().unwrap();
    /// log::warn!("retrying upload");
    /// ```
    pub fn install(self) -> Result<(), log::SetLoggerError> {
        log::set_boxed_logger(Box::new(self))?;
        log::set_max_level(log::LevelFilter::Trace);
        Ok(())
    }
}

impl log::Log for Translator {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        let Some(scope) = Scope::current_if_enabled() else {
            return false;
        };
        scope.prepare("log").is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some(scope) = Scope::current_if_enabled() else {
            return;
        };
        let Some(pending) = scope.prepare("log") else {
            return;
        };
        let fields = Scope::suppress(|| {
            let mut entries = Entries::default();
            if record.key_values().visit(&mut entries).is_err() {
                warn("log", "could not capture all fields");
            }
            entries.0
        });
        let mut body = Vec::with_capacity(fields.len() + 2);
        let mut error_key = None;
        for (key, (value, is_error)) in &fields {
            if *is_error && error_key.is_none() {
                error_key = Some(key.as_str().into());
            }
            body.push((key.as_str(), Value::from(value)));
        }
        let level = match record.level() {
            Level::Error => "error",
            Level::Warn => "warn",
            Level::Info => "info",
            Level::Debug => "debug",
            Level::Trace => "trace",
        };
        let explicit_level = fields.contains_key("level");
        if !explicit_level {
            body.push(("level", Value::Str(level)));
        }
        let message;
        let formatted_message = if fields.contains_key("message") {
            Some(Scope::suppress(|| record.args().to_string()).into())
        } else {
            let value = match record.args().as_str() {
                Some(text) => Value::Str(text),
                None => {
                    message = Scope::suppress(|| Value::Fmt(*record.args()).to_owned_value());
                    Value::from(&message)
                }
            };
            body.push(("message", value));
            None
        };
        monotelemetry_core::__private::emit_record(
            pending,
            monotelemetry_core::__private::Origin::Log {
                level: record.level().as_str(),
                explicit_level,
                formatted_message,
                error_key,
            },
            record.target(),
            record.module_path(),
            record.file(),
            record.line(),
            Fields(&body),
        );
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, (JsonValue, bool)>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        let field = match value.to_borrowed_error() {
            Some(error) => (error.to_string().into(), true),
            None => (Value::serde(&value).to_owned_value(), false),
        };
        self.0.insert(key, field);
        Ok(())
    }
}
