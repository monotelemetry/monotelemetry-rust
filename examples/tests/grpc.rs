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

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_stream::Stream;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::transport::Endpoint;
use tonic::transport::Server;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::HealthCheckResponse;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::health_server::Health;
use tonic_health::pb::health_server::HealthServer;
use tower::Layer;
use tower::ServiceExt;

#[derive(Default)]
struct HealthService {
    started: Notify,
    cancelled: Notify,
}

struct Pending<'a>(&'a Notify);

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        monotelemetry::event!("health.cancelled", service = "pending");
        self.0.notify_one();
    }
}

#[tonic::async_trait]
impl Health for HealthService {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        tokio::task::yield_now().await;
        let service = request.into_inner().service;
        if service == "pending" {
            let _pending = Pending(&self.cancelled);
            self.started.notify_one();
            return std::future::pending().await;
        }
        if service == "b" {
            monotelemetry::event!("health.rejected", service);
            return Err(Status::failed_precondition("unavailable"));
        }
        monotelemetry::event!("health.checked", service);
        Ok(Response::new(HealthCheckResponse::default()))
    }

    type WatchStream = Pin<Box<dyn Stream<Item = Result<HealthCheckResponse, Status>> + Send>>;

    async fn watch(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        monotelemetry::event!("watch.opened");
        let updates = tokio_stream::iter([1, 2]).map(|status| {
            monotelemetry::event!("watch.sent", status);
            Ok(HealthCheckResponse { status })
        });
        Ok(Response::new(Box::pin(updates)))
    }
}

#[tokio::test]
async fn grpc_isolates_concurrent_calls_and_reuses_the_channel() {
    let output = Recorder::default();
    let local = {
        let emitter = Emitter::builder()
            .source("service", "health")
            .sink(output.clone())
            .build();
        Scope::current()
            .with(emitter)
            .with(Context::current().with("tenant_id", "local"))
    };
    let server_layer = tower::layer::layer_fn(move |routes: tonic::service::Routes| {
        let handler = propagation_tower::server_layer().layer(routes);
        let local = local.clone();
        tower::service_fn(move |request| handler.clone().oneshot(request).in_scope(local.clone()))
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        Endpoint::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let service = Arc::new(HealthService::default());
    let server = tokio::spawn(
        Server::builder()
            .layer(server_layer)
            .add_service(HealthServer::from_arc(service.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let channel = endpoint.connect().await.unwrap();
    let client_layer = propagation_tower::client_layer();
    let client = HealthClient::new(client_layer.layer(channel));
    let check = |service: &'static str| {
        let mut client = client.clone();
        async move {
            let response = client
                .check(HealthCheckRequest {
                    service: service.into(),
                })
                .await;
            if service == "b" {
                assert_eq!(response.unwrap_err().code(), Code::FailedPrecondition);
            } else {
                response.unwrap();
            }
        }
    };
    let base = Scope::current();
    let fields = Context::from_scope(&base)
        .with("project_id", "p1")
        .with("user_id", "U7")
        .with("tenant_id", "remote");
    let request_scope = |id: &str| base.with(fields.clone().with("request_id", id));
    let mut waiting = client.clone();
    let pending = tokio::spawn(
        async move {
            waiting
                .check(HealthCheckRequest {
                    service: "pending".into(),
                })
                .await
        }
        .in_scope(request_scope("in-flight")),
    );
    timeout(Duration::from_secs(5), service.started.notified())
        .await
        .unwrap();
    tokio::join!(
        check("a").in_scope(request_scope("a,1")),
        check("b").in_scope(request_scope("b=2")),
    );
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    timeout(Duration::from_secs(5), service.cancelled.notified())
        .await
        .unwrap();
    check("c").await;

    let mut events = output.take();
    events.sort_by_key(|e| e.body.get("service").unwrap().as_str().unwrap().to_owned());
    let calls = [
        ("health.checked", Some("a,1")),
        ("health.rejected", Some("b=2")),
        ("health.checked", None),
        ("health.cancelled", Some("in-flight")),
    ];
    assert_eq!(events.len(), calls.len());
    for (event, (name, expected)) in events.iter().zip(calls) {
        assert_eq!(event.source.get("service").unwrap(), "health");
        assert_eq!(event.name, name);
        assert_eq!(event.context.get("request_id"), expected);
        assert_eq!(event.context.get("tenant_id"), Some("local"));
        assert_eq!(event.context.len(), 1 + 3 * usize::from(expected.is_some()));
    }

    let mut client = client;
    let mut updates = client
        .watch(HealthCheckRequest::default())
        .in_scope(request_scope("C9"))
        .await
        .unwrap()
        .into_inner();
    for status in [1, 2] {
        assert_eq!(updates.message().await.unwrap().unwrap().status, status);
    }
    assert!(updates.message().await.unwrap().is_none());
    server.abort();
    let events = output.take();
    assert_eq!(events.len(), 3);
    for (event, name) in events
        .iter()
        .zip(["watch.opened", "watch.sent", "watch.sent"])
    {
        assert_eq!(event.name, name);
        assert_eq!(event.source.get("service").unwrap(), "health");
        assert_eq!(event.context.get("request_id"), Some("C9"));
        assert_eq!(event.context.get("tenant_id"), Some("local"));
        assert_eq!(event.context.get("user_id"), Some("U7"));
        assert_eq!(event.context.get("project_id"), Some("p1"));
        assert_eq!(event.context.len(), 4);
    }
}
