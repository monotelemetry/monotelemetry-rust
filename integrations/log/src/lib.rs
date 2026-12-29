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

use std::borrow::Cow;
use std::collections::BTreeMap;

use log::kv;
use monotelemetry_core::__private::Origin;
use monotelemetry_core::__private::to_json;
use monotelemetry_core::__private::warn;
use monotelemetry_core::Body;
use monotelemetry_core::Scope;
use monotelemetry_core::Timestamp;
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
        Scope::current().prepare("log").is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let scope = Scope::current();
        let Some(pending) = scope.prepare("log") else {
            return;
        };
        let (fields, message) = Scope::suppress(|| {
            let mut entries = Entries::default();
            if record.key_values().visit(&mut entries).is_err() {
                warn("log", "could not capture all fields");
            }
            (entries.0, to_json(record.args()))
        });
        let mut error_key = None;
        let mut body: Body = fields
            .into_iter()
            .map(|(key, (value, is_error))| {
                let key = match key.to_static_str() {
                    Some(key) => Cow::Borrowed(key),
                    None => Cow::Owned(key.as_str().to_owned()),
                };
                if is_error && error_key.is_none() {
                    error_key = Some(key.clone());
                }
                (key, value)
            })
            .collect();
        let origin = Origin::log(&mut body, record.level().as_str(), Some(message), error_key);
        pending.emit_record(
            origin,
            Timestamp::now(),
            (record.target(), record.module_path()),
            (record.file(), record.line()),
            body,
            None,
        );
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, (JsonValue, bool)>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        let field = match value.to_borrowed_error() {
            Some(error) => (to_json(&format_args!("{error}")), true),
            None => (to_json(&value), false),
        };
        self.0.insert(key, field);
        Ok(())
    }
}
