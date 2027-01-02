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

use std::fmt::Display;
use std::io;
use std::io::Write as _;
use std::sync::Mutex;
use std::time::Instant;

/// Reports a capture or delivery problem on stderr. For up to 64 recent component and message
/// pairs, repeated reports are suppressed for 60 seconds regardless of detail.
/// Use an empty string for no detail. Omit event data, credentials and raw driver errors.
///
/// ```rust
/// monotelemetry::diagnostic("Archive", "write failed", "8 records");
/// ```
pub fn diagnostic(component: &'static str, message: &'static str, detail: impl Display) {
    static RECENT: Mutex<Vec<(&str, &str, Instant)>> = Mutex::new(Vec::new());
    let Ok(mut recent) = RECENT.lock() else {
        return;
    };
    recent.retain(|(_, _, at)| at.elapsed().as_secs() < 60);
    if recent
        .iter()
        .any(|&(c, m, _)| c == component && m == message)
    {
        return;
    }
    if recent.len() >= 64 {
        recent.remove(0);
    }
    recent.push((component, message, Instant::now()));
    drop(recent);

    let detail = detail.to_string();
    let mut stderr = io::stderr().lock();
    if detail.is_empty() {
        let _ = writeln!(stderr, "MonoTelemetry: {component} {message}");
    } else {
        let _ = writeln!(stderr, "MonoTelemetry: {component} {message} ({detail})");
    }
}
