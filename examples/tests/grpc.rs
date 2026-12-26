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

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_propagation::Propagator;
use monotelemetry_test::Recorder;
use tokio::net::TcpListener;
use tokio_stream::Stream;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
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

struct HealthService;

#[tonic::async_trait]
impl Health for HealthService {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        tokio::task::yield_now().await;
        monotelemetry::event!("health.checked", service = request.into_inner().service);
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
    let local = Emitter::builder()
        .source("service", "health")
        .sink(output.clone())
        .build()
        .scope()
        .with("tenant_id", "local");
    let server_layer = Propagator::new().server_layer(local);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        Endpoint::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(
        Server::builder()
            .layer(server_layer)
            .add_service(HealthServer::new(HealthService))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let channel = endpoint.connect().await.unwrap();
    let client_layer = Propagator::new().client_layer();
    let client = HealthClient::new(client_layer.layer(channel));
    let check = |service: &'static str| {
        let mut client = client.clone();
        async move {
            client
                .check(HealthCheckRequest {
                    service: service.into(),
                })
                .await
                .unwrap();
        }
    };
    let parent = Scope::current()
        .with("project_id", "p1")
        .with("user_id", "U7")
        .with("tenant_id", "remote");
    tokio::join!(
        check("a").in_scope(parent.with("request_id", "a,1")),
        check("b").in_scope(parent.with("request_id", "b=2")),
    );
    check("c").await;

    let mut events = output.take();
    events.sort_by_key(|e| e.body["service"].as_str().unwrap().to_owned());
    assert_eq!(events.len(), 3);
    for (event, expected) in events.iter().zip([Some("a,1"), Some("b=2"), None]) {
        assert_eq!(event.source["service"], "health");
        assert_eq!(event.context.get("request_id"), expected);
        assert_eq!(event.context.get("tenant_id"), Some("local"));
        assert_eq!(event.context.len(), 1 + 3 * usize::from(expected.is_some()));
    }

    let mut client = client;
    let mut updates = client
        .watch(HealthCheckRequest::default())
        .in_scope(parent.with("request_id", "C9"))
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
        assert_eq!(event.source["service"], "health");
        assert_eq!(event.context.get("request_id"), Some("C9"));
        assert_eq!(event.context.get("tenant_id"), Some("local"));
        assert_eq!(event.context.get("user_id"), Some("U7"));
        assert_eq!(event.context.get("project_id"), Some("p1"));
        assert_eq!(event.context.len(), 4);
    }
}
