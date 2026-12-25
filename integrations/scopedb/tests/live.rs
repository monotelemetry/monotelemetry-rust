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

use std::env;

use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::Timestamp;
use monotelemetry_propagation::Propagator;
use monotelemetry_scopedb::ScopeDBSink;
use monotelemetry_scopedb::scopedb_client::Client;
use monotelemetry_scopedb::scopedb_client::Value;

#[tokio::test]
#[ignore]
async fn round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(env::var("SCOPEDB_ENDPOINT")?)
        .api_key(env::var("SCOPEDB_API_KEY")?)
        .build()?;
    let table = client.table(env::var("SCOPEDB_TABLE")?);
    let sink = ScopeDBSink::new(table.clone())?;
    let memory = MemorySink::new();
    let emitter = |service| {
        Emitter::builder()
            .source("service", service)
            .sink(memory.clone())
            .sink(sink.clone())
            .build()
    };
    monotelemetry_log::Translator::new().install()?;
    monotelemetry_tracing::Translator::new().install()?;
    let run_id = Timestamp::now().as_nanosecond().to_string();
    let comments = emitter("comments")
        .scope()
        .with("run_id", &run_id)
        .with("post_id", "P42")
        .with("user_id", "U7")
        .with("session_id", "S1");
    {
        let _scope = comments.enter();
        monotelemetry::event!(
            "comment.posted",
            replies = 3,
            flags = { public: true },
            tags = ["a", "中文"],
            ids = [u64::MAX, 7]
        );
        log::warn!(target: "comments", "moderation pending");
    }
    sink.flush().await?;
    assert_eq!(sink.stats().committed_rows, 2);
    let propagator = Propagator::new();
    let headers = propagator.inject(&comments);
    let indexer = emitter("indexer").scope();
    let incoming = propagator.extract(&indexer, headers.baggage.as_deref(), None, None);
    assert_eq!(incoming.get("session_id"), Some("S1"));
    {
        let _scope = incoming.enter();
        let _span = tracing::info_span!("index", shard = 7).entered();
        tracing::info!(name: "comment.indexed", tokens = 12);
    }
    sink.shutdown().await?;
    assert_eq!(sink.stats().committed_rows, 5);
    assert_eq!(sink.stats().committed_rows, 5);
    let rows = client
        .query(format!(
            "FROM {} WHERE context['run_id'] = '{run_id}' SELECT time, name, body, source, context",
            table.identifier()
        ))
        .await?
        .into_objects()?;
    let expected = memory.take();
    assert!(expected.iter().all(|e| e.context.get("span_id").is_none()));
    assert_eq!(rows.len(), 5);
    assert_eq!(expected.len(), rows.len());
    for event in expected {
        let name = Value::String(event.name.clone());
        let row = rows.iter().find(|row| row["name"] == name).unwrap();
        assert_eq!(row["time"], Value::Timestamp(event.time));
        let mut json = serde_json::to_value(&event)?;
        if event.name == "comment.posted" {
            json["body"]["ids"][0] = u64::MAX.to_string().into();
        }
        for field in ["body", "source", "context"] {
            let Value::Object(raw) = &row[field] else {
                panic!("expected object in {field}")
            };
            assert!(!raw.contains("$serde_json::"));
            assert_eq!(serde_json::from_str::<serde_json::Value>(raw)?, json[field]);
        }
    }
    Ok(())
}
