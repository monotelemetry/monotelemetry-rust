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

use std::io;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::Value;
use monotelemetry_batch::attach_trace;
pub use scopedb_client;
use scopedb_client::AppendDeliveryReport;
use scopedb_client::AppendFailurePolicy;
use scopedb_client::AppendStream;
use scopedb_client::AppendStreamBuilder;
use scopedb_client::AppendStreamStats;
use scopedb_client::Error;
use scopedb_client::Table;
use serde_json::Value as Json;
use tokio::runtime::Builder;

#[derive(Clone)]
pub struct ScopeDBSink {
    stream: AppendStream,
    stop: tokio::sync::mpsc::Sender<()>,
}

impl ScopeDBSink {
    pub fn new(table: Table) -> io::Result<Self> {
        Self::from_builder(
            table
                .append_stream()
                .failure_policy(AppendFailurePolicy::Continue)
                .attempt_timeout(Duration::from_secs(5)),
        )
    }

    pub fn from_builder(builder: AppendStreamBuilder) -> io::Result<Self> {
        let (ready, started) = mpsc::sync_channel(1);
        let (stop, mut stopping) = tokio::sync::mpsc::channel(1);
        thread::Builder::new()
            .name("monotelemetry-scopedb".into())
            .spawn(move || {
                Scope::suppress(|| {
                    let runtime = match Builder::new_current_thread().enable_all().build() {
                        Ok(runtime) => runtime,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return;
                        }
                    };
                    runtime.block_on(async move {
                        let stream = match builder.build() {
                            Ok(stream) => stream,
                            Err(error) => {
                                let _ = ready.send(Err(io::Error::other(error)));
                                return;
                            }
                        };
                        if ready.send(Ok(stream.clone())).is_ok() {
                            stopping.recv().await;
                        }
                        let _ = stream.shutdown().await;
                    });
                })
            })?;
        let stream = started.recv().map_err(io::Error::other)??;
        Ok(Self { stream, stop })
    }

    pub fn stats(&self) -> AppendStreamStats {
        self.stream.stats()
    }

    pub async fn flush(&self) -> Result<AppendDeliveryReport, Error> {
        self.stream.flush().await
    }

    pub async fn shutdown(&self) -> Result<AppendDeliveryReport, Error> {
        let _ = self.stop.try_send(());
        self.stop.closed().await;
        self.stream.shutdown().await
    }
}

impl Sink for ScopeDBSink {
    fn emit(&self, event: &Event<'_>) {
        let mut context = event.context.clone();
        attach_trace(&mut context);
        let event = &Event {
            context: &context,
            ..*event
        };
        if event.body.iter().all(|(_, value)| match value {
            Value::Uint(n) => i64::try_from(n).is_ok(),
            Value::Object(_) | Value::Array(_) | Value::Serde(_) => false,
            _ => true,
        }) {
            let _ = self.stream.try_send(event);
            return;
        }
        let mut row = event.to_owned();
        for value in row.body.values_mut() {
            encode_integers(value);
        }
        let _ = self.stream.try_send(&row);
    }
}

fn encode_integers(value: &mut Json) {
    match value {
        Json::Number(n) if n.is_u64() && !n.is_i64() => *value = Json::String(n.to_string()),
        Json::Array(values) => {
            for item in values {
                encode_integers(item);
            }
        }
        Json::Object(fields) => {
            for field in fields.values_mut() {
                encode_integers(field);
            }
        }
        _ => {}
    }
}
