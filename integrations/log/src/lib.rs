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
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::diagnostic;
use monotelemetry::event::Body;
use monotelemetry::event::Value;
use monotelemetry::event::capture;
use monotelemetry::scope::Binding;
use monotelemetry::suppress;
use monotelemetry_core::dispatch::prepare;

/// Routes log records through the active MonoTelemetry emitter.
///
/// ```rust
/// let translator = monotelemetry_log::Translator::default();
/// let logger: &dyn log::Log = &translator;
/// ```
#[derive(Clone, Default)]
pub struct Translator {
    emitter: Option<Binding>,
}

impl Translator {
    /// Sends captured logs to this emitter with the IDs active at each call.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// # use monotelemetry_log::Translator;
    /// let output = Emitter::builder()
    ///     .sink(monotelemetry::sink::TerminalSink::new())
    ///     .build();
    /// let logger = Translator::new(output);
    /// ```
    pub fn new(emitter: Emitter) -> Self {
        Self {
            emitter: Some(emitter.into()),
        }
    }
}

/// Installs the global logger and sets the runtime level filter to `Trace`. Returns an error if
/// a logger is already installed.
///
/// ```rust
/// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
/// monotelemetry_log::install().unwrap();
/// log::warn!("retrying upload");
/// ```
pub fn install() -> Result<(), log::SetLoggerError> {
    static LOGGER: Translator = Translator { emitter: None };
    log::set_logger(&LOGGER)?;
    log::set_max_level(log::LevelFilter::Trace);
    Ok(())
}

impl log::Log for Translator {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        let _emitter = self.emitter.clone().map(Scope::bind);
        prepare("log").is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let _emitter = self.emitter.clone().map(Scope::bind);
        let Some(pending) = prepare("log") else {
            return;
        };
        let (fields, message) = suppress(|| {
            let mut entries = Entries::default();
            if record.key_values().visit(&mut entries).is_err() {
                diagnostic("log", "could not capture all fields", "");
            }
            let message = (!entries.0.contains_key(&kv::Key::from_str("message")))
                .then(|| Value::from(record.args().to_string()));
            (entries.0, message)
        });
        let mut body: Body = fields
            .into_iter()
            .map(|(key, value)| {
                let key = match key.to_static_str() {
                    Some(key) => Cow::Borrowed(key),
                    None => Cow::Owned(key.as_str().to_owned()),
                };
                (key, value)
            })
            .collect();
        if !body.contains_key("level") {
            body.insert("level", record.level().as_str().to_ascii_lowercase().into());
        }
        if let Some(message) = message {
            body.insert("message", message);
        }
        pending.emit(|source, _| {
            if !source.contains_key("component") {
                let target = record.target();
                let component = if target.is_empty() {
                    record.module_path().unwrap_or_default()
                } else {
                    target
                };
                if !component.is_empty() {
                    source.insert("component", component.into());
                }
            }
            if !source.contains_key("code_location") {
                let file = record.file().unwrap_or_default();
                if let Some(line) = record.line() {
                    source.insert("code_location", format!("{file}:{line}").into());
                } else if !file.is_empty() {
                    source.insert("code_location", file.into());
                }
            }
            body
        });
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, Value>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        let field = match value.to_borrowed_error() {
            Some(error) => Value::from(error.to_string()),
            None => capture(&value),
        };
        self.0.insert(key, field);
        Ok(())
    }
}
