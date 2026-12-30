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

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::Request;
use axum::routing::post;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::sink::TerminalSink;
use monotelemetry_test::Recorder;
use tokio::net::TcpListener;
use tower::ServiceBuilder;
use tower::ServiceExt;

async fn notify(Path(recipient_id): Path<String>) {
    let task = async move {
        monotelemetry::event!("notification.sent", recipient_id);
    };
    tokio::spawn(task.in_current_scope()).await.unwrap();
}

#[tokio::main]
async fn main() -> Result<(), tower::BoxError> {
    monotelemetry::init("comments", TerminalSink::new())?;
    let sent = Recorder::default();
    let notifications = Emitter::builder()
        .source("service", "notifications")
        .sink(TerminalSink::new())
        .sink(sent.clone())
        .build();
    let propagation = monotelemetry_tower::propagate();
    let app = Router::new()
        .route("/notify/{recipient_id}", post(notify))
        .layer(
            propagation
                .clone()
                .with_scope(notifications.scope())
                .server_layer(),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let client = ServiceBuilder::new()
        .layer(propagation.client_layer())
        .buffer(16)
        .service(Client::builder(TokioExecutor::new()).build_http::<Body>());
    let comment = Scope::current()
        .with("user_id", "U7")
        .with("post_id", "P42")
        .with("comment_id", "C9");
    let recipients = ["U2", "U5"];
    async {
        monotelemetry::event!(
            "comment.posted",
            characters = 128,
            mentions = recipients.len()
        );
        for recipient_id in recipients {
            monotelemetry::event!("mention.queued", recipient_id);
        }
        for recipient_id in recipients {
            let request = Request::post(format!("http://{address}/notify/{recipient_id}"))
                .body(Body::empty())?;
            let response = client.clone().oneshot(request).await?;
            assert!(response.status().is_success());
        }
        Ok::<_, tower::BoxError>(())
    }
    .in_scope(comment.clone())
    .await?;
    server.abort();

    let events = sent.take();
    assert_eq!(events.len(), recipients.len());
    for (event, recipient_id) in events.iter().zip(recipients) {
        assert_eq!(event.name, "notification.sent");
        assert_eq!(event.source.get_str("service").unwrap(), "notifications");
        assert_eq!(event.context, comment.context());
        assert_eq!(event.body.len(), 1);
        assert_eq!(event.body["recipient_id"], recipient_id);
    }
    Ok(())
}
