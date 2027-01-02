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

use std::collections::HashMap;
use std::time::Duration;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use monotelemetry_tracecontext::TraceIdSink;
use poem::Body;
use poem::Endpoint;
use poem::EndpointExt;
use poem::Request;
use poem::Route;
use poem::Server;
use poem::endpoint::make;
use poem::listener::TcpAcceptor;
use propagation::Protocols;
use reqwest::Client;
use tokio::net::TcpListener;
use tokio_stream::StreamExt;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[tokio::test]
async fn reqwest_propagates_to_selected_poem_routes() {
    let events = Recorder::default();
    let app = Emitter::builder()
        .source("service", "indexer")
        .sink(TraceIdSink::new(events.clone()))
        .build();
    let index = make(|_| async {
        tokio::task::yield_now().await;
        monotelemetry::event!("file.indexed");
        let scope = Scope::current();
        let mut headers: HashMap<_, _> = Protocols::default()
            .inject(&scope, |_| None)
            .into_iter()
            .collect();
        format!(
            "{}:{}:{}",
            Context::from_scope(&scope)
                .get("file_id")
                .unwrap_or_default(),
            headers.remove("traceparent").unwrap_or_default(),
            headers.remove("tracestate").unwrap_or_default()
        )
    })
    .with(propagation_poem::server())
    .around(move |inner, request| {
        let local = Scope::current()
            .with(app.clone())
            .with(Context::current().with("workspace_id", "local"));
        async move { inner.call(request).await }.in_scope(local)
    });
    let public = make(|_| async {
        let scope = Scope::current();
        assert!(Context::from_scope(&scope).is_empty());
        assert!(Protocols::default().inject(&scope, |_| None).is_empty());
        "ok"
    });
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let external = format!("http://{}/private", other.local_addr().unwrap());
    let routes = Route::new()
        .at("/index", index)
        .at("/public", public)
        .at(
            "/same",
            make(|_| async { poem::web::Redirect::temporary("/index") }),
        )
        .at(
            "/external",
            make(move |_| {
                let url = external.clone();
                async move { poem::web::Redirect::temporary(url) }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = Server::new_with_acceptor(TcpAcceptor::from_tokio(listener).unwrap());
    let server = tokio::spawn(async move { server.run(routes).await.unwrap() });
    let http = Client::new();
    let transport = Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let client = reqwest_middleware::ClientBuilder::new(transport)
        .with(propagation_reqwest::ClientPropagation::default())
        .build();
    let upload = Protocols::default().receive(
        &Scope::default().with(
            Context::default()
                .with("workspace_id", "remote")
                .with("file_id", "F42")
                .with("owner", "from_scope"),
        ),
        |name| match name {
            "traceparent" => Some(PARENT.as_bytes()),
            "tracestate" => Some("vendor=one".as_bytes()),
            _ => None,
        },
    );
    let first = client
        .get(format!("{url}/index"))
        .header("baggage", "owner=explicit;property")
        .send()
        .in_scope(upload.clone());
    let second = client
        .get(format!("{url}/index"))
        .send()
        .in_scope(Scope::default().with(Context::default().with("file_id", "F43")));
    let (a, b) = tokio::join!(first, second);
    assert_eq!(
        a.unwrap().text().await.unwrap(),
        format!("F42:{PARENT}:vendor=one")
    );
    assert_eq!(b.unwrap().text().await.unwrap(), "F43::");
    assert_eq!(Context::current().get("file_id"), None);

    let mut records = events.take();
    records.sort_by_key(|r| r.context.get("file_id").unwrap().to_owned());
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.source.get("service").unwrap(), "indexer");
        assert_eq!(record.context.get("workspace_id"), Some("local"));
    }
    assert_eq!(records[0].context.get("owner"), Some("explicit"));
    assert_eq!(records[0].context.get("trace_id"), Some(&PARENT[3..35]));
    assert_eq!(records[1].context.len(), 2);

    let response = client
        .get(format!("{url}/public"))
        .send()
        .in_scope(upload.clone())
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), "ok");
    let response = client
        .get(format!("{url}/same"))
        .send()
        .in_scope(upload.clone())
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
    let response = client
        .get(format!("{url}/external"))
        .send()
        .in_scope(upload.clone())
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), other.accept())
            .await
            .is_err()
    );
    let response = http
        .get(format!("{url}/index"))
        .send()
        .in_scope(upload)
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), "::");
    server.abort();
}

#[tokio::test]
async fn poem_scopes_stream_polling_and_cancellation() {
    struct Watch;

    impl Drop for Watch {
        fn drop(&mut self) {
            monotelemetry::event!("watch.closed");
        }
    }

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let route = make(|_| async {
        let watch = Watch;
        Body::from_bytes_stream(tokio_stream::iter(["first", "second"]).map(move |chunk| {
            let _watch = &watch;
            monotelemetry::event!("watch.sent");
            Ok::<_, std::io::Error>(chunk)
        }))
    })
    .with(propagation_poem::server());
    let request = Request::builder()
        .header("baggage", "file_id=F42,other=shared")
        .finish();
    let response = route.call(request).bind(app).await.unwrap();
    let mut stream = response.into_body().into_bytes_stream();
    assert_eq!(stream.next().await.unwrap().unwrap(), "first");
    drop(stream);
    assert_eq!(Context::current().get("file_id"), None);
    let records = events.take();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].name, "watch.sent");
    assert_eq!(records[1].name, "watch.closed");
    for record in records {
        assert_eq!(record.context.get("file_id"), Some("F42"));
        assert_eq!(record.context.get("other"), Some("shared"));
        assert_eq!(record.context.len(), 2);
    }
}
