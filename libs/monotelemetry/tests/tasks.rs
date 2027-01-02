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
use std::rc::Rc;
use std::task::Context as TaskContext;
use std::task::Poll;
use std::thread;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use tokio_stream::Stream;
use tokio_stream::StreamExt;

#[test]
fn entered_scopes_restore_the_live_parent_after_early_exit() {
    fn save(scope: &Scope) -> Result<(), &'static str> {
        let _guard = scope.enter();
        monotelemetry::event!("comment.rejected");
        Err("invalid")?;
        Ok(())
    }

    let events = Recorder::default();
    let root = Scope::current().with(Emitter::builder().sink(events.clone()).build());
    let _guard = root.enter();
    let outer = root
        .with(Context::from_scope(&root).with("comment_id", "C1"))
        .enter();
    let inner = root
        .with(Context::from_scope(&root).with("comment_id", "C2"))
        .enter();
    drop(outer);
    assert_eq!(
        save(&root.with(Context::from_scope(&root).with("comment_id", "C3"))),
        Err("invalid")
    );
    monotelemetry::event!("comment.posted");
    drop(inner);
    monotelemetry::event!("worker.ready");
    let records = events.take();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].context.get("comment_id"), Some("C3"));
    assert_eq!(records[1].context.get("comment_id"), Some("C2"));
    assert!(records[2].context.is_empty());
}

#[tokio::test]
async fn enter_and_in_scope_cover_creation_and_polling() {
    let scope = Scope::current().with(Context::current().with("comment_id", "C9"));
    let task = {
        let _scope = scope.enter();
        assert_eq!(Context::current().get("comment_id"), Some("C9"));
        async {
            tokio::task::yield_now().await;
            Context::current().get("comment_id").unwrap().to_owned()
        }
        .in_current_scope()
    };
    assert!(Context::current().get("comment_id").is_none());
    assert_eq!(task.await, "C9");
    assert!(Context::current().get("comment_id").is_none());
}

#[tokio::test]
async fn in_scope_captures_at_binding_even_when_spawned_elsewhere() {
    let events = Recorder::default();
    let service = Emitter::builder()
        .source("service", "notifications")
        .sink(events.clone())
        .build();
    let scope = Scope::current()
        .with(service.clone())
        .with(Context::current().with("comment_id", "C9"));
    let task = async {
        tokio::task::yield_now().await;
        monotelemetry::event!("task.started");
        let send = || monotelemetry::event!("notification.sent");
        tokio::task::spawn_blocking(send.in_current_scope())
            .await
            .unwrap();
    };
    let child = {
        let _scope = scope.enter();
        task.in_current_scope()
    };
    let other = Scope::current()
        .with(service)
        .with(Context::current().with("comment_id", "C10"));
    async {
        tokio::spawn(child).await.unwrap();
        assert_eq!(Context::current().get("comment_id"), Some("C10"));
    }
    .in_scope(other)
    .await;
    assert_eq!(Context::current().get("comment_id"), None);
    let events = events.take();
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event.context.get("comment_id"), Some("C9"));
        assert_eq!(event.source.get("service").unwrap(), "notifications");
    }
}

#[tokio::test]
async fn local_tasks_keep_independent_scopes_on_one_thread() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut tasks = Vec::new();
            for id in ["U7", "U2"] {
                let value = Rc::new(id);
                let _scope = Scope::bind(Context::current().with("user_id", id));
                let task = async move {
                    tokio::task::yield_now().await;
                    assert_eq!(Context::current().get("user_id"), Some(*value));
                };
                tasks.push(tokio::task::spawn_local(task.in_current_scope()));
            }
            for task in tasks {
                task.await.unwrap();
            }
            assert_eq!(Context::current().get("user_id"), None);
        })
        .await;
}

#[test]
fn closures_capture_the_scope_before_dispatch_and_return_their_result() {
    let request = Scope::current().with(Context::current().with("request_id", "R1"));
    let work = || Context::current().get("request_id").unwrap().to_owned();
    let bound = {
        let _scope = request.enter();
        work.in_current_scope()
    };
    assert_eq!(thread::spawn(bound).join().unwrap(), "R1");
    let expected = String::from("R1");
    thread::scope(|threads| {
        let check = || {
            assert_eq!(
                Context::current().get("request_id"),
                Some(expected.as_str())
            )
        };
        threads.spawn(check.in_scope(request)).join().unwrap();
    });
    assert!(Context::current().get("request_id").is_none());
}

#[tokio::test]
async fn streams_restore_the_consumer_scope_on_pending_items_and_drop() {
    struct Chunks(bool);

    impl Stream for Chunks {
        type Item = String;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<String>> {
            monotelemetry::event!("chunk.polled");
            if !self.0 {
                self.0 = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Some(
                Context::current().get("request_id").unwrap().to_owned(),
            ))
        }
    }

    impl Drop for Chunks {
        fn drop(&mut self) {
            monotelemetry::event!("stream.dropped");
        }
    }

    let events = Recorder::default();
    let scope = Scope::current().with(Emitter::builder().sink(events.clone()).build());
    let mut chunks = {
        let _scope = scope
            .with(Context::from_scope(&scope).with("request_id", "R1"))
            .enter();
        Chunks(false).in_current_scope()
    };
    async move {
        assert_eq!(chunks.next().await.as_deref(), Some("R1"));
        assert_eq!(Context::current().get("request_id"), Some("R2"));
        drop(chunks);
        assert_eq!(Context::current().get("request_id"), Some("R2"));
    }
    .in_scope(scope.with(Context::from_scope(&scope).with("request_id", "R2")))
    .await;
    let events = events.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].name, "stream.dropped");
    for event in events {
        assert_eq!(event.context.get("request_id"), Some("R1"));
    }
}

#[tokio::test]
async fn the_innermost_emitter_handles_the_task_and_its_callers_route_is_restored() {
    let audit_records = Recorder::default();
    let app_records = Recorder::default();
    let audit = Emitter::builder().sink(audit_records.clone()).build();
    let app = Emitter::builder().sink(app_records.clone()).build();
    let file = Context::current().with("file_id", "F42");
    let base = Scope::new()
        .with(audit.clone())
        .with(app.clone())
        .with(file);
    async {
        async {
            tokio::task::yield_now().await;
            monotelemetry::event!("file.checked");
        }
        .bind(audit)
        .bind(app)
        .await;
        monotelemetry::event!("file.saved");
    }
    .in_scope(base)
    .await;
    let checked = audit_records.take();
    let saved = app_records.take();
    assert_eq!(checked.len(), 1);
    assert_eq!(saved.len(), 1);
    assert_eq!(checked[0].name, "file.checked");
    assert_eq!(saved[0].name, "file.saved");
    assert_eq!(checked[0].context.get("file_id"), Some("F42"));
    assert_eq!(saved[0].context, checked[0].context);
}
