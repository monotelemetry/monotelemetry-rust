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

use std::io;

use monotelemetry::Emitter;
use monotelemetry_bigquery::BigQuerySink;
use monotelemetry_bigquery::QueueConfig;

#[tokio::test]
async fn rejects_invalid_destinations_before_authentication() {
    for table in [
        "events",
        "project.dataset.",
        "project.bad/name.events",
        "a.b.c.d",
    ] {
        assert!(
            matches!(BigQuerySink::new(table), Err(err) if err.kind() == io::ErrorKind::InvalidInput)
        );
    }
    let queue = QueueConfig {
        max_queue_size: 0,
        ..QueueConfig::default()
    };
    assert!(
        matches!(BigQuerySink::builder("demo-project.app.events").queue(queue).auto_create_table(true).build().await, Err(err) if err.kind() == io::ErrorKind::InvalidInput)
    );
}

#[tokio::test]
async fn authentication_failures_keep_event_data_out_of_diagnostics() {
    let invalid = concat!(env!("CARGO_MANIFEST_DIR"), "/schema.sql");
    if std::env::var("GOOGLE_APPLICATION_CREDENTIALS").as_deref() != Ok(invalid) {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "authentication_failures_keep_event_data_out_of_diagnostics",
            ])
            .env("GOOGLE_APPLICATION_CREDENTIALS", invalid)
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert_eq!(text.matches("BigQuerySink batch write failed").count(), 1);
        assert!(text.contains("permission denied"));
        assert!(!text.contains("schema.sql"));
        assert!(!text.contains("private"));
        return;
    }
    let setup = BigQuerySink::builder("demo-project.app.events")
        .auto_create_table(true)
        .build()
        .await;
    assert!(matches!(setup, Err(err) if err.kind() == io::ErrorKind::PermissionDenied));
    let sink = BigQuerySink::new("demo-project.app.events").unwrap();
    let app = Emitter::builder().sink(sink.clone()).build();
    for _ in 0..2 {
        monotelemetry::event!(app, "private.event", text = "private data");
        sink.flush().await;
    }
    sink.shutdown().await;
}
