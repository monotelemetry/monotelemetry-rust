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
use monotelemetry::propagation;
use monotelemetry::propagation::TraceContext;
use monotelemetry_test::Recorder;
use poem::Endpoint;
use poem::EndpointExt;
use scopes::Key;
use tower::Layer;
use tower::Service;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn client_scope() -> Scope {
    propagation::receive(
        &Context::default()
            .with("user", "alice")
            .with("trace_id", "domain")
            .attach(&Scope::default()),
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
    monotelemetry_tower::inject_request(&mut request);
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
        monotelemetry_tower::inject_request(&mut request);
        monotelemetry_tower::inject_request(&mut request);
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
    monotelemetry_tower::inject_request(&mut request);
    monotelemetry_tower::inject_request(&mut request);
    let fields = request.headers().get_all("baggage");
    assert_eq!(fields.iter().count(), 1);
    assert_eq!(
        request.headers()["baggage"],
        "tenant=T1;source=otel,note=a%3db;flag"
    );
}

fn check_request_scope() {
    let scope = Scope::current();
    let fields = Context::from(&scope);
    assert_eq!(fields.get("tenant"), Some("verified"));
    assert_eq!(fields.get("user"), Some("alice"));
    assert_eq!(fields.get("trace_id"), Some("domain"));
    assert_eq!(
        propagation::trace_context(&scope).unwrap().tracestate(),
        Some("example=1")
    );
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
async fn inbound_requests_keep_outer_bindings_but_start_with_fresh_ids() {
    static TENANT: Key<&str> = Key::new();

    async fn handle() -> &'static str {
        tokio::task::yield_now().await;
        assert_eq!(TENANT.get(), Some("current"));
        assert!(propagation::trace_context(&Scope::current()).is_none());
        monotelemetry::event!("request.handled");
        "ok"
    }

    let mut service =
        monotelemetry_tower::server_layer().layer(tower::service_fn(|_: Request<()>| async {
            handle().await;
            Ok::<_, Infallible>(Response::new(http_body_util::Empty::<web::Bytes>::new()))
        }));
    let endpoint = poem::endpoint::make(|_| handle()).with(monotelemetry_poem::server());
    let app = actix::init_service(
        App::new()
            .wrap(monotelemetry_actix::server())
            .default_service(web::to(handle)),
    )
    .await;

    let events = Recorder::default();
    let emitter = Emitter::builder().sink(events.clone()).build();
    let outer = {
        let _tenant = TENANT.bind("current");
        let _emitter = emitter.bind();
        propagation::receive(
            &Context::current()
                .with("user", "outer")
                .attach(&Scope::current()),
            |name| (name == "traceparent").then_some(PARENT.as_bytes()),
        )
    };
    async {
        let request = Request::builder()
            .header("baggage", "file=1")
            .body(())
            .unwrap();
        service.call(request).await.unwrap();
        let request = poem::Request::builder()
            .header("baggage", "file=2")
            .finish();
        endpoint.call(request).await.unwrap();
        let request = actix::TestRequest::get()
            .insert_header(("baggage", "file=3"))
            .to_request();
        actix::call_service(&app, request).await;
        assert_eq!(Context::current().get("user"), Some("outer"));
        assert!(propagation::trace_context(&Scope::current()).is_some());
    }
    .in_scope(outer)
    .await;
    assert_eq!(TENANT.get(), None);
    let events = events.take();
    assert_eq!(events.len(), 3);
    for (event, file) in events.iter().zip(["1", "2", "3"]) {
        assert_eq!(event.context.get("file"), Some(file));
        assert_eq!(event.context.len(), 1);
    }
}

#[tokio::test]
async fn tower_scopes_service_dispatch_and_response_body_even_on_cancellation() {
    let local = Context::default()
        .with("tenant", "verified")
        .attach(&Scope::default());
    let handler = tower::service_fn(|_: Request<()>| {
        check_request_scope();
        async {
            tokio::task::yield_now().await;
            check_request_scope();
            Ok::<_, Infallible>(Response::new(CheckBody))
        }
    });
    let mut service = monotelemetry_tower::client_layer().layer(
        monotelemetry_tower::server_layer()
            .with_scope(local)
            .layer(handler),
    );
    for consume in [true, false] {
        let request = Request::builder()
            .header("baggage", "tenant=unverified")
            .body(())
            .unwrap();
        let future = {
            let _client = client_scope().enter();
            service.call(request)
        };
        let mut body = future.await.unwrap().into_body();
        assert!(Context::current().is_empty());
        if consume {
            assert!(body.frame().await.is_none());
        }
        drop(body);
        assert!(propagation::trace_context(&Scope::current()).is_none());
    }
}

#[tokio::test]
async fn poem_extracts_both_protocols_into_an_independent_request_scope() {
    let handler = poem::endpoint::make_sync(move |_| {
        let scope = Scope::current();
        let fields = Context::from(&scope);
        assert_eq!(fields.get("user"), Some("bob"));
        assert_eq!(fields.get("trace_id"), None);
        assert_eq!(
            propagation::trace_context(&scope).and_then(TraceContext::tracestate),
            Some("a=1,b=2")
        );
        "ok"
    })
    .with(monotelemetry_poem::server());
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
        let scope = Scope::current();
        let fields = Context::from(&scope);
        assert!(propagation::trace_context(&scope).is_none());
        assert_eq!(fields.get("user"), Some("alice"));
        assert_eq!(fields.get("trace_id"), None);
        "ok"
    })
    .with(
        monotelemetry_poem::server().with_scope(propagation::receive(&Scope::default(), |name| {
            (name == "traceparent").then_some(PARENT.as_bytes())
        })),
    );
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
    assert!(propagation::trace_context(&Scope::current()).is_none());
}

#[test]
fn reqwest_and_awc_forward_to_actix_with_redirect_and_header_boundaries() {
    actix_web::rt::System::new().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = HttpServer::new(|| {
            App::new().wrap(monotelemetry_actix::server()).route(
                "/",
                web::get().to(|| async {
                    let scope = Scope::current();
                    let fields = Context::from(&scope);
                    let user = fields.get("user").unwrap_or("-");
                    let trace_id = fields.get("trace_id").unwrap_or("-");
                    let parent =
                        propagation::trace_context(&scope).map_or("-", |ctx| ctx.traceparent());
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

            let client =
                monotelemetry_reqwest::client(reqwest::Client::builder().no_proxy()).unwrap();
            let response = client.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 302);
            assert_eq!(
                response.text().await.unwrap(),
                format!("alice domain {PARENT}")
            );

            let client = reqwest_middleware::ClientBuilder::new(plain)
                .with(monotelemetry_reqwest::ClientPropagation)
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
                .wrap(monotelemetry_actix::ClientPropagation::default())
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
