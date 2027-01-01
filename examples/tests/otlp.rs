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

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::Uri;
use axum::routing::post;
use monotelemetry::Emitter;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::suppress;
use monotelemetry_test::Recorder;
mod common;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use prost::Message;
use tokio::sync::oneshot;

#[test]
fn global_otlp_output_filters_verbose_transport_logs() {
    if std::env::var_os("MTEL_COLLECTOR_TEST").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("MTEL_COLLECTOR_TEST", "1")
            .env("OTEL_SERVICE_NAME", "configured")
            .env(
                "OTEL_RESOURCE_ATTRIBUTES",
                "service.name=other,cloud.region=west",
            )
            .args([
                "--exact",
                "global_otlp_output_filters_verbose_transport_logs",
            ])
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/ingest/v1/logs?tenant=abc",
        listener.local_addr().unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    let (events, observed) = mpsc::channel();
    let (stop, stopped) = oneshot::channel();
    let receiver = std::thread::spawn(move || {
        suppress(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let collector = Router::new().route(
                        "/ingest/v1/logs",
                        post(move |uri: Uri, body: Bytes| {
                            assert_eq!(uri.query(), Some("tenant=abc"));
                            let batch = ExportLogsServiceRequest::decode(body).unwrap();
                            for resource in batch.resource_logs {
                                let attrs = resource.resource.unwrap().attributes;
                                for (key, expected) in [
                                    ("service.name", "comments"),
                                    ("cloud.region", "east"),
                                    ("service.version", "1"),
                                ] {
                                    let field = attrs.iter().find(|a| a.key == key).unwrap();
                                    assert_eq!(
                                        field.value.as_ref().unwrap().value,
                                        Some(Value::StringValue(expected.into()))
                                    );
                                }
                                for scope in resource.scope_logs {
                                    for record in scope.log_records {
                                        events.send(record.event_name).unwrap();
                                    }
                                }
                            }
                            async {}
                        }),
                    );
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    axum::serve(listener, collector)
                        .with_graceful_shutdown(async { stopped.await.unwrap() })
                        .await
                        .unwrap();
                });
        });
    });
    let app = Emitter::builder()
        .source("service", "comments")
        .source("component", "api")
        .source("cloud_region", "east")
        .source("service_version", "1");
    let (sink, provider) = common::collector(&app, &endpoint);
    let local = Recorder::default();
    let export = FilterSink::by_event(sink, |event| {
        !matches!(
            event.body.get("level").and_then(|level| level.as_str()),
            Some("trace" | "debug")
        )
    });
    app.sink(export)
        .sink(local.clone())
        .build()
        .install()
        .unwrap();
    monotelemetry_tracing::install().unwrap();
    monotelemetry_log::install().unwrap();
    tracing::debug!(name: "comment.lookup", "looking up comment");
    monotelemetry::event!("comment.posted");
    log::info!(target: "reqwest::connect", "connection ready");
    tracing::warn!(name: "comment.retry", target: "hyper", "retry");
    provider.force_flush().unwrap();
    let mut names = Vec::new();
    for _ in 0..3 {
        names.push(observed.recv_timeout(Duration::from_secs(3)).unwrap());
    }
    names.sort();
    assert_eq!(names, ["comment.posted", "comment.retry", "log"]);
    provider.force_flush().unwrap();
    provider.shutdown().unwrap();
    stop.send(()).unwrap();
    receiver.join().unwrap();
    assert_eq!(observed.into_iter().count(), 0);
    assert!(
        local
            .take()
            .iter()
            .any(|event| event.name == "comment.lookup")
    );
}
