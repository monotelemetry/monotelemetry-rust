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

/// Reports a capture or delivery problem on stderr at most once per minute per component and
/// message. Keep variable details out of the message and omit event data and credentials.
///
/// ```rust
/// monotelemetry::diagnostic("Archive", "write failed", " (8 records)");
/// ```
pub fn diagnostic(component: &str, message: impl Display, detail: impl Display) {
    static RECENT: Mutex<Vec<(String, Instant)>> = Mutex::new(Vec::new());
    let line = format!("MonoTelemetry: {component} {message}");
    let Ok(mut recent) = RECENT.lock() else {
        return;
    };
    recent.retain(|(_, at)| at.elapsed().as_secs() < 60);
    if recent.iter().any(|(text, _)| *text == line) {
        return;
    }
    if recent.len() >= 64 {
        recent.remove(0);
    }
    recent.push((line.clone(), Instant::now()));
    drop(recent);
    let _ = writeln!(io::stderr().lock(), "{line}{detail}");
}
