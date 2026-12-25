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
use std::time::Duration;

use actix_web::App;
use actix_web::HttpResponse;
use actix_web::HttpServer;
use actix_web::web;
use monotelemetry::Emitter;
use monotelemetry::InScope;
use monotelemetry::Scope;
use monotelemetry::event;
use monotelemetry_otel::OtelSink;
use monotelemetry_w3c::Propagator;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use prost::Message;
use tokio::sync::mpsc;
use tokio::time::timeout;

#[actix_web::test]
async fn concurrent_actix_requests_reach_the_otlp_receiver() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let builder = Emitter::builder().source("service", "notifications");
    let sink = OtelSink::http(builder.source_fields(), &url).unwrap();
    let emitter = builder.sink(sink.clone()).build();
    let policy = Propagator::new(["post_id", "user_id", "tenant_id", "app"]);
    let client = awc::Client::builder().wrap(policy.actix_client()).finish();
    let server = HttpServer::new(move || {
        let tx = tx.clone();
        App::new()
            .wrap(
                policy.actix_server(
                    emitter
                        .scope()
                        .with("tenant_id", "verified")
                        .with("service", "context"),
                ),
            )
            .route(
                "/notify",
                web::post().to(|| async {
                    tokio::task::yield_now().await;
                    let scope = Scope::current();
                    event!("notification.sent", service = "body", mentions = 2);
                    scope.get("user_id").unwrap().to_owned()
                }),
            )
            .route(
                "/v1/logs",
                web::post().to(move |data: web::Bytes| {
                    let batch = ExportLogsServiceRequest::decode(data).unwrap();
                    tx.send(batch).unwrap();
                    async {
                        HttpResponse::Ok()
                            .content_type("application/x-protobuf")
                            .finish()
                    }
                }),
            )
    })
    .workers(2)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);

    let send = |user: &'static str| {
        let client = client.clone();
        let uri = format!("{url}/notify");
        async move {
            let request = client
                .post(uri)
                .insert_header(("baggage", "app=comments;v=1"));
            let mut res = if user == "U7" {
                request.freeze().unwrap().send().await.unwrap()
            } else {
                request.send().await.unwrap()
            };
            assert_eq!(res.body().await.unwrap(), user);
        }
        .with_scope(
            Scope::current()
                .with("tenant_id", "untrusted")
                .with("local_only", "private")
                .with("app", "overridden")
                .with("user_id", user)
                .with("post_id", "P42, 中文"),
        )
    };
    tokio::join!(send("U7"), send("U8"));
    assert!(Scope::current().get("user_id").is_none());
    tokio::task::spawn_blocking(move || {
        sink.flush().unwrap();
        sink.shutdown().unwrap();
    })
    .await
    .unwrap();
    let mut users = Vec::new();
    while users.len() < 2 {
        let batch = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        for resource in batch.resource_logs {
            let source = resource.resource.unwrap();
            assert!(source.attributes.iter().any(|field| {
                field.key == "service.name"
                    && field.value.as_ref().unwrap().value
                        == Some(Value::StringValue("notifications".into()))
            }));
            for scope in resource.scope_logs {
                for record in scope.log_records {
                    assert_eq!(record.event_name, "notification.sent");
                    let field = |group: &str, key: &str| {
                        let attr = record.attributes.iter().find(|kv| kv.key == group)?;
                        let Value::KvlistValue(map) = attr.value.as_ref()?.value.as_ref()? else {
                            return None;
                        };
                        let kv = map.values.iter().find(|kv| kv.key == key)?;
                        kv.value.as_ref()?.value.clone()
                    };
                    assert_eq!(field("body", "mentions"), Some(Value::IntValue(2)));
                    assert_eq!(
                        field("body", "service"),
                        Some(Value::StringValue("body".into()))
                    );
                    assert_eq!(field("source", "service"), None);
                    assert_eq!(field("source", "location"), None);
                    assert_eq!(
                        field("context", "service"),
                        Some(Value::StringValue("context".into()))
                    );
                    let context = |key| field("context", key);
                    assert_eq!(context("app"), Some(Value::StringValue("comments".into())));
                    assert_eq!(
                        context("tenant_id"),
                        Some(Value::StringValue("verified".into()))
                    );
                    assert_eq!(
                        context("post_id"),
                        Some(Value::StringValue("P42, 中文".into()))
                    );
                    assert_eq!(context("local_only"), None);
                    let Some(Value::StringValue(id)) = context("user_id") else {
                        panic!()
                    };
                    users.push(id);
                }
            }
        }
    }
    users.sort();
    assert_eq!(users, ["U7", "U8"]);
    handle.stop(false).await;
}
