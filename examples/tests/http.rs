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
use axum::body::to_bytes;
use axum::http::Request;
use axum::http::Response;
use axum::routing::get;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use tokio_stream::StreamExt;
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
        .layer(monotelemetry_tower::server_layer().with_scope(service.scope()));
    let request = Request::get("/")
        .header("baggage", "comment_id=C9,other=shared")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let mut body = response.into_body().into_data_stream();
    async move {
        assert_eq!(body.next().await.unwrap().unwrap(), "first");
        assert_eq!(Context::current().get("comment_id"), Some("C10"));
        drop(body);
        assert_eq!(Context::current().get("comment_id"), Some("C10"));
    }
    .in_scope(
        Context::current()
            .with("comment_id", "C10")
            .attach(&Scope::current()),
    )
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
        let stream = tokio_stream::once(()).map(|()| {
            Ok::<_, Infallible>(
                Context::current()
                    .get("comment_id")
                    .unwrap_or_default()
                    .to_owned(),
            )
        });
        let mut response = Response::new(Body::from_stream(stream));
        *response.headers_mut() = request.into_parts().0.headers;
        Ok::<_, Infallible>(response)
    });
    let client = ServiceBuilder::new()
        .layer(monotelemetry_tower::client_layer())
        .buffer(2)
        .service(echo);
    let call = || client.clone().oneshot(Request::new(()));
    let base = Scope::current();
    let fields = Context::from(&base).with("user_id", "U7");
    let comment = |id: &str| fields.clone().with("comment_id", id).attach(&base);
    let (a, b) = tokio::join!(
        call().in_scope(comment("C9")),
        call().in_scope(comment("C10")),
    );
    for (response, id) in [(a.unwrap(), "C9"), (b.unwrap(), "C10")] {
        assert_eq!(
            response.headers()["baggage"],
            format!("user_id=U7,comment_id={id}")
        );
        let body = Body::new(response.into_body());
        assert_eq!(to_bytes(body, 64).await.unwrap(), id);
        assert!(Context::current().get("comment_id").is_none());
    }
    assert!(!call().await.unwrap().headers().contains_key("baggage"));

    let buffered = ServiceBuilder::new()
        .buffer(2)
        .layer(monotelemetry_tower::client_layer())
        .service(echo);
    let mut request = Request::new(());
    {
        let _scope = comment("C11").enter();
        monotelemetry_tower::inject_request(&mut request);
    }
    assert_eq!(
        buffered.oneshot(request).await.unwrap().headers()["baggage"],
        "user_id=U7,comment_id=C11"
    );
}
