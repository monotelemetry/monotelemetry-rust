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

use ::baggage::propagation;
use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_scopedb::ScopeDBSink;
use monotelemetry_scopedb::scopedb_client::Client;
use monotelemetry_scopedb::scopedb_client::Value;
use monotelemetry_test::Recorder;

#[tokio::test]
#[ignore]
async fn round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(env::var("SCOPEDB_ENDPOINT")?)
        .api_key(env::var("SCOPEDB_API_KEY")?)
        .build()?;
    let table = client.table(env::var("SCOPEDB_TABLE")?);
    let sink = ScopeDBSink::builder(table.clone())
        .auto_create_table(true)
        .build()
        .await?;
    let memory = Recorder::default();
    let emitter = |service| {
        Emitter::builder()
            .source("service", service)
            .sink(memory.clone())
            .sink(sink.clone())
            .build()
    };
    monotelemetry_log::install()?;
    monotelemetry_tracing::install()?;
    let run_id = Timestamp::now().as_nanosecond().to_string();
    let producer = emitter("comments");
    let indexer = emitter("indexer");
    let comments = Scope::current().with(&producer).with(
        Context::current()
            .with("run_id", &run_id)
            .with("post_id", "P42")
            .with("user_id", "U7")
            .with("session_id", "S1"),
    );
    {
        let _scope = comments.enter();
        monotelemetry::event!(
            "comment.posted",
            replies = 3,
            flags = serde_json::json!({"public":true}),
            tags = ["a", "中文"],
            ids = [u64::MAX, 7]
        );
        log::warn!(target: "comments", "moderation pending");
    }
    sink.flush().await;
    let outgoing = propagation::inject(&comments, |_| None);
    let incoming = propagation::receive(&Scope::current().with(&indexer), |name| {
        outgoing
            .iter()
            .filter(move |(k, _)| *k == name)
            .map(|(_, v)| v.as_bytes())
    });
    assert_eq!(Context::from(&incoming).get("session_id"), Some("S1"));
    {
        let _scope = incoming.enter();
        let _span = tracing::info_span!("index", shard = 7).entered();
        tracing::info!(name: "comment.indexed", tokens = 12);
    }
    sink.shutdown().await;
    let rows = client
        .query(format!(
            "FROM {} WHERE context['run_id'] = '{run_id}' SELECT time, name, body, source, context",
            table.identifier()
        ))
        .await?
        .into_objects()?;
    let expected = memory.take();
    assert!(expected.iter().all(|e| e.context.get("span_id").is_none()));
    assert_eq!(rows.len(), 4);
    assert_eq!(expected.len(), rows.len());
    for event in expected {
        let name = Value::String(event.name.to_string());
        let row = rows.iter().find(|row| row["name"] == name).unwrap();
        assert_eq!(
            row["time"],
            Value::Timestamp(Timestamp::from_nanosecond(i128::from(event.time))?)
        );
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
