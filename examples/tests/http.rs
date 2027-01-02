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

use axum::Router;
use axum::body::Body;
use axum::http::Request;
use axum::http::Response;
use axum::routing::get;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use tokio_stream::StreamExt;
use tower::Service;
use tower::ServiceBuilder;
use tower::ServiceExt;
use tower::service_fn;

#[tokio::test]
async fn response_frames_and_cancellation_keep_the_request_scope() {
    struct Watch;

    impl Drop for Watch {
        fn drop(&mut self) {
            monotelemetry::event!("watch.closed");
        }
    }

    async fn watch() -> Body {
        let watch = Watch;
        monotelemetry::event!("watch.opened");
        Body::from_stream(tokio_stream::iter(["first", "second"]).map(move |chunk| {
            let _watch = &watch;
            monotelemetry::event!("watch.sent", chunk);
            Ok::<_, Infallible>(chunk)
        }))
    }

    let events = Recorder::default();
    let service = Emitter::builder()
        .source("service", "comments")
        .sink(events.clone())
        .build();
    let app = Router::new()
        .route("/", get(watch))
        .layer(propagation_tower::server_layer());
    let request = Request::get("/")
        .header("baggage", "comment_id=C9,other=shared")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).bind(service).await.unwrap();
    let mut body = response.into_body().into_data_stream();
    async move {
        assert_eq!(body.next().await.unwrap().unwrap(), "first");
        assert_eq!(Context::current().get("comment_id"), Some("C10"));
        drop(body);
        assert_eq!(Context::current().get("comment_id"), Some("C10"));
    }
    .bind(Context::current().with("comment_id", "C10"))
    .await;

    let events = events.take();
    assert_eq!(events.len(), 3);
    for (event, name) in events
        .iter()
        .zip(["watch.opened", "watch.sent", "watch.closed"])
    {
        assert_eq!(event.name, name);
        assert_eq!(event.source.get("service").unwrap(), "comments");
        assert_eq!(event.context.get("comment_id"), Some("C9"));
        assert_eq!(event.context.get("other"), Some("shared"));
        assert_eq!(event.context.len(), 2);
    }
}

#[tokio::test]
async fn client_injects_before_the_buffer_dispatches_to_a_worker() {
    let echo = service_fn(|request: Request<()>| async move {
        let mut response = Response::new(());
        *response.headers_mut() = request.into_parts().0.headers;
        Ok::<_, Infallible>(response)
    });
    let client = ServiceBuilder::new()
        .layer(propagation_tower::client_layer())
        .buffer(2)
        .service(echo);
    let call = || client.clone().oneshot(Request::new(()));
    let base = Scope::current();
    let fields = Context::from_scope(&base).with("user_id", "U7");
    let comment = |id: &str| base.with(fields.clone().with("comment_id", id));
    let (a, b) = tokio::join!(
        call().in_scope(comment("C9")),
        call().in_scope(comment("C10")),
    );
    for (response, id) in [(a.unwrap(), "C9"), (b.unwrap(), "C10")] {
        assert_eq!(
            response.headers()["baggage"],
            format!("user_id=U7,comment_id={id}")
        );
        assert!(Context::current().get("comment_id").is_none());
    }
    assert!(!call().await.unwrap().headers().contains_key("baggage"));

    let buffered = ServiceBuilder::new()
        .buffer(2)
        .layer(propagation_tower::client_layer())
        .service(echo);
    let mut request = Request::new(());
    {
        let _scope = comment("C11").enter();
        propagation_tower::client_layer().inject_request(&mut request);
    }
    assert_eq!(
        buffered.oneshot(request).await.unwrap().headers()["baggage"],
        "user_id=U7,comment_id=C11"
    );
}

#[tokio::test]
async fn conditional_client_injects_at_dispatch_without_rebinding_the_response() {
    for trusted in [true, false] {
        let echo = service_fn(|request: Request<()>| async move {
            let fields = Context::current();
            Ok::<_, Infallible>((request.into_parts().0.headers, fields))
        });
        let mut client = ServiceBuilder::new()
            .option_layer(trusted.then(propagation_tower::client_layer))
            .service(echo);
        let pending = {
            let _guard = Scope::bind(Context::current().with("file_id", "F42"));
            client.call(Request::new(()))
        };
        let (headers, fields) = pending.await.unwrap();
        assert_eq!(
            headers.get("baggage").map(|v| v.to_str().unwrap()),
            trusted.then_some("file_id=F42")
        );
        assert!(fields.is_empty());
    }
}
