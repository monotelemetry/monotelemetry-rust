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
use std::convert::Infallible;
use std::net::TcpListener;
use std::pin::Pin;
use std::task::Context as TaskContext;
use std::task::Poll;

use actix_web::App;
use actix_web::HttpResponse;
use actix_web::HttpServer;
use actix_web::test as actix;
use actix_web::web;
use http::Request;
use http::Response;
use http_body::Body;
use http_body::Frame;
use http_body_util::BodyExt;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use poem::Endpoint;
use poem::EndpointExt;
use propagation::Protocols;
use scopes::Key;
use tower::Layer;
use tower::Service;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn client_scope() -> Scope {
    Protocols::default().receive(
        &Scope::default().with(
            Context::default()
                .with("user", "alice")
                .with("trace_id", "domain"),
        ),
        |name| match name {
            "traceparent" => Some(PARENT.as_bytes()),
            "tracestate" => Some("example=1".as_bytes()),
            _ => None,
        },
    )
}

#[test]
fn tower_merges_baggage_and_preserves_explicit_trace_headers() {
    let _guard = client_scope().enter();
    let mut request = Request::new(());
    propagation_tower::client_layer().inject_request(&mut request);
    let headers = request.headers();
    assert_eq!(headers.len(), 3);
    assert!(headers["baggage"].is_sensitive());
    assert_eq!(headers["baggage"], "user=alice,trace_id=domain");
    assert_eq!(headers["traceparent"], PARENT);
    assert_eq!(headers["tracestate"], "example=1");
    assert!(headers["tracestate"].is_sensitive());

    for (explicit, missing) in [("traceparent", "tracestate"), ("tracestate", "traceparent")] {
        let mut request = Request::builder()
            .header("baggage", "user=bob;priority")
            .header("baggage", "team=abc")
            .header(explicit, "explicit")
            .body(())
            .unwrap();
        propagation_tower::client_layer().inject_request(&mut request);
        propagation_tower::client_layer().inject_request(&mut request);
        let headers = request.headers();
        assert_eq!(headers[explicit], "explicit");
        assert!(!headers.contains_key(missing));
        assert_eq!(
            headers.get_all("baggage").iter().collect::<Vec<_>>(),
            ["user=bob;priority,team=abc,trace_id=domain"]
        );
    }
}

#[test]
fn tower_combines_existing_fields_without_local_additions() {
    let mut request = Request::builder()
        .header("baggage", "tenant=T1;source=otel")
        .header("baggage", "note=a%3db;flag")
        .body(())
        .unwrap();
    propagation_tower::client_layer().inject_request(&mut request);
    propagation_tower::client_layer().inject_request(&mut request);
    let fields = request.headers().get_all("baggage");
    assert_eq!(fields.iter().count(), 1);
    assert_eq!(
        request.headers()["baggage"],
        "tenant=T1;source=otel,note=a%3db;flag"
    );
}

fn outgoing_headers() -> HashMap<&'static str, String> {
    Protocols::default()
        .inject(&Scope::current(), |_| None)
        .into_iter()
        .map(|(name, value)| (name, value.into_owned()))
        .collect()
}

fn check_request_scope() {
    let fields = Context::current();
    assert_eq!(fields.get("tenant"), Some("verified"));
    assert_eq!(fields.get("user"), Some("alice"));
    assert_eq!(fields.get("trace_id"), Some("domain"));
    assert_eq!(outgoing_headers()["tracestate"], "example=1");
}

struct CheckBody;

impl Body for CheckBody {
    type Data = web::Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        check_request_scope();
        Poll::Ready(None)
    }
}

impl Drop for CheckBody {
    fn drop(&mut self) {
        check_request_scope();
    }
}

#[actix_web::test]
async fn inbound_requests_preserve_local_ids_and_bindings_and_replace_the_trace() {
    static TENANT: Key<&str> = Key::new();

    async fn handle() -> &'static str {
        tokio::task::yield_now().await;
        assert_eq!(TENANT.get(), Some("current"));
        assert!(!outgoing_headers().contains_key("traceparent"));
        monotelemetry::event!("request.handled");
        "ok"
    }

    let mut service =
        propagation_tower::server_layer().layer(tower::service_fn(|_: Request<()>| async {
            handle().await;
            Ok::<_, Infallible>(Response::new(http_body_util::Empty::<web::Bytes>::new()))
        }));
    let endpoint = poem::endpoint::make(|_| handle()).with(propagation_poem::server());
    let app = actix::init_service(
        App::new()
            .wrap(propagation_actix::server())
            .default_service(web::to(handle)),
    )
    .await;

    let events = Recorder::default();
    let emitter = Emitter::builder().sink(events.clone()).build();
    let outer = {
        let _tenant = Scope::bind(TENANT.value("current"));
        let _emitter = Scope::bind(emitter);
        Protocols::default().receive(
            &Scope::current().with(Context::current().with("user", "outer")),
            |name| (name == "traceparent").then_some(PARENT.as_bytes()),
        )
    };
    async {
        let request = Request::builder()
            .header("baggage", "file=1,user=remote")
            .body(())
            .unwrap();
        service.call(request).await.unwrap();
        let request = poem::Request::builder()
            .header("baggage", "file=2,user=remote")
            .finish();
        endpoint.call(request).await.unwrap();
        let request = actix::TestRequest::get()
            .insert_header(("baggage", "file=3,user=remote"))
            .to_request();
        actix::call_service(&app, request).await;
        assert_eq!(Context::current().get("user"), Some("outer"));
        assert_eq!(outgoing_headers()["traceparent"], PARENT);
    }
    .in_scope(outer)
    .await;
    assert_eq!(TENANT.get(), None);
    let events = events.take();
    assert_eq!(events.len(), 3);
    for (event, file) in events.iter().zip(["1", "2", "3"]) {
        assert_eq!(event.context.get("file"), Some(file));
        assert_eq!(event.context.get("user"), Some("outer"));
        assert_eq!(event.context.len(), 2);
    }
}

#[tokio::test]
async fn tower_scopes_service_dispatch_and_response_body_even_on_cancellation() {
    let local = Scope::default().with(Context::default().with("tenant", "verified"));
    let handler = tower::service_fn(|_: Request<()>| {
        check_request_scope();
        async {
            tokio::task::yield_now().await;
            check_request_scope();
            Ok::<_, Infallible>(Response::new(CheckBody))
        }
    });
    let mut service = propagation_tower::server_layer().layer(handler);
    for consume in [true, false] {
        let mut request = Request::builder()
            .header("baggage", "tenant=unverified")
            .body(())
            .unwrap();
        {
            let _client = client_scope().enter();
            propagation_tower::client_layer().inject_request(&mut request);
        }
        let future = {
            let _local = local.enter();
            service.call(request)
        };
        let mut body = future.await.unwrap().into_body();
        assert!(Context::current().is_empty());
        if consume {
            assert!(body.frame().await.is_none());
        }
        drop(body);
        assert!(!outgoing_headers().contains_key("traceparent"));
    }
}

#[tokio::test]
async fn poem_preserves_local_fields_and_replaces_incoming_trace_state() {
    let handler = poem::endpoint::make_sync(move |_| {
        let fields = Context::current();
        assert_eq!(fields.get("user"), Some("alice"));
        assert_eq!(fields.get("trace_id"), Some("domain"));
        assert_eq!(outgoing_headers()["tracestate"], "a=1,b=2");
        "ok"
    })
    .with(propagation_poem::server());
    let mut request = poem::Request::builder()
        .header("baggage", "user=bob")
        .header("traceparent", PARENT)
        .header("tracestate", "a=1")
        .finish();
    request
        .headers_mut()
        .append("tracestate", "b=2".parse().unwrap());
    handler
        .call(request)
        .in_scope(client_scope())
        .await
        .unwrap();
}

#[tokio::test]
async fn poem_isolates_requests_and_rejects_multiple_parents() {
    let app = poem::endpoint::make(|_| async {
        tokio::task::yield_now().await;
        let fields = Context::current();
        assert!(!outgoing_headers().contains_key("traceparent"));
        assert_eq!(fields.get("user"), Some("alice"));
        assert_eq!(fields.get("trace_id"), Some("domain"));
        "ok"
    })
    .with(propagation_poem::server());
    let mut request = poem::Request::builder()
        .header("baggage", "user=alice")
        .finish();
    request
        .headers_mut()
        .append("traceparent", PARENT.parse().unwrap());
    request
        .headers_mut()
        .append("traceparent", PARENT.parse().unwrap());
    app.call(request).in_scope(client_scope()).await.unwrap();
    assert!(!outgoing_headers().contains_key("traceparent"));
}

#[test]
fn reqwest_and_awc_forward_to_actix_with_redirect_and_header_boundaries() {
    actix_web::rt::System::new().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = HttpServer::new(|| {
            App::new().wrap(propagation_actix::server()).route(
                "/",
                web::get().to(|| async {
                    let fields = Context::current();
                    let user = fields.get("user").unwrap_or("-");
                    let trace_id = fields.get("trace_id").unwrap_or("-");
                    let headers = outgoing_headers();
                    let parent = headers.get("traceparent").map_or("-", String::as_str);
                    HttpResponse::Found()
                        .insert_header(("location", "http://127.0.0.1:1/"))
                        .body(format!("{user} {trace_id} {parent}"))
                }),
            )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        let running = actix_web::rt::spawn(server);
        async {
            let plain = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            let response = plain.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 302);
            assert_eq!(response.text().await.unwrap(), "- - -");

            let client = propagation_reqwest::client(reqwest::Client::builder().no_proxy())
                .build()
                .unwrap();
            let response = client.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 302);
            assert_eq!(
                response.text().await.unwrap(),
                format!("alice domain {PARENT}")
            );

            let client = reqwest_middleware::ClientBuilder::new(plain)
                .with(propagation_reqwest::ClientPropagation::default())
                .build();
            let response = client.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 302);
            assert_eq!(
                response.text().await.unwrap(),
                format!("alice domain {PARENT}")
            );

            let client = awc::Client::builder()
                .disable_redirects()
                .timeout(std::time::Duration::from_secs(5))
                .wrap(propagation_actix::ClientPropagation::default())
                .finish();
            let frozen = client
                .get(&url)
                .insert_header(("baggage", "user=bob"))
                .insert_header(("tracestate", "local=value"))
                .freeze()
                .unwrap();
            let mut response = frozen.send().await.unwrap();
            assert_eq!(response.status(), 302);
            assert_eq!(response.body().await.unwrap(), "bob domain -");
        }
        .in_scope(client_scope())
        .await;
        handle.stop(false).await;
        running.await.unwrap().unwrap();
    });
}
