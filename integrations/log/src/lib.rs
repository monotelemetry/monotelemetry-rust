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
use std::time::SystemTime;

use log::kv;
use monotelemetry::__private::to_json;
use monotelemetry::__private::warn;
use monotelemetry::Scope;
use monotelemetry::event::Body;
use serde_json::Value as JsonValue;

/// Routes log records through the active MonoTelemetry emitter.
///
/// ```rust
/// let translator = monotelemetry_log::Translator;
/// let logger: &dyn log::Log = &translator;
/// ```
#[derive(Clone, Copy, Default)]
pub struct Translator;

/// Installs the global logger and sets the runtime level filter to `Trace`. Returns an error if
/// a logger is already installed.
///
/// ```rust
/// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
/// monotelemetry_log::install().unwrap();
/// log::warn!("retrying upload");
/// ```
pub fn install() -> Result<(), log::SetLoggerError> {
    log::set_logger(&Translator)?;
    log::set_max_level(log::LevelFilter::Trace);
    Ok(())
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
            let message = (!entries.0.contains_key(&kv::Key::from_str("message")))
                .then(|| JsonValue::String(record.args().to_string()));
            (entries.0, message)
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
        if !body.contains_key("level") {
            body.insert(
                "level".into(),
                record.level().as_str().to_ascii_lowercase().into(),
            );
        }
        if let Some(message) = message {
            body.insert("message".into(), message);
        }
        let (target, module) = (record.target(), record.module_path());
        let (file, line) = (record.file(), record.line());
        let error_field = error_key.as_deref();
        let time = SystemTime::now();
        let component = if target.is_empty() {
            module.unwrap_or_default()
        } else {
            target
        };
        let component = match record.module_path_static() {
            _ if component.is_empty() => None,
            Some(path) if path == component => Some(path.into()),
            _ => Some(component.to_owned().into()),
        };
        let file = file.unwrap_or_default();
        let location = match line {
            Some(line) => Some(format!("{file}:{line}").into()),
            None if file.is_empty() => None,
            None => Some(match record.file_static() {
                Some(path) => path.into(),
                None => file.to_owned().into(),
            }),
        };
        pending.emit(
            component,
            location,
            |source| {
                if let Some(key) = error_field
                    && !source.contains_key("error_field")
                {
                    source.insert("error_field".into(), key.into());
                }
                body
            },
            time,
        );
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, (JsonValue, bool)>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        let field = match value.to_borrowed_error() {
            Some(error) => (JsonValue::String(error.to_string()), true),
            None => (to_json(&value), false),
        };
        self.0.insert(key, field);
        Ok(())
    }
}
