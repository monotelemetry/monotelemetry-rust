use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::thread;

use monotelemetry::Emitter;
use monotelemetry::InScope;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use tokio_stream::Stream;
use tokio_stream::StreamExt;

#[tokio::test]
async fn run_async_scopes_both_creation_and_polling() {
    let scope = Scope::current().with("comment_id", "C9");
    let task = scope.run_async(|| {
        assert_eq!(Scope::current().get("comment_id"), Some("C9"));
        async {
            tokio::task::yield_now().await;
            Scope::current().get("comment_id").unwrap().to_owned()
        }
    });
    assert!(Scope::current().get("comment_id").is_none());
    assert_eq!(task.await, "C9");
    assert!(Scope::current().get("comment_id").is_none());
}

#[tokio::test]
async fn in_scope_captures_at_binding_even_when_spawned_elsewhere() {
    let events = MemorySink::new();
    let service = Emitter::builder()
        .source("service", "notifications")
        .sink(events.clone())
        .build();
    let scope = service.scope().with("comment_id", "C9");
    let task = async {
        tokio::task::yield_now().await;
        monotelemetry::event!("task.started");
        let send = || monotelemetry::event!("notification.sent");
        tokio::task::spawn_blocking(send.in_scope()).await.unwrap();
    };
    let child = scope.run_sync(|| task.in_scope());
    let other = service.scope().with("comment_id", "C10");
    other
        .bind(async {
            tokio::spawn(child).await.unwrap();
            assert_eq!(Scope::current().get("comment_id"), Some("C10"));
        })
        .await;
    assert_eq!(Scope::current().get("comment_id"), None);
    let events = events.take();
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event.context.get("comment_id"), Some("C9"));
        assert_eq!(event.source.get("service"), Some("notifications"));
    }
}

#[tokio::test]
async fn local_tasks_keep_independent_scopes_on_one_thread() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut tasks = Vec::new();
            for id in ["U7", "U2"] {
                let value = Rc::new(id);
                tasks.push(Scope::current().with("user_id", id).run_sync(|| {
                    let task = async move {
                        tokio::task::yield_now().await;
                        assert_eq!(Scope::current().get("user_id"), Some(*value));
                    };
                    tokio::task::spawn_local(task.in_scope())
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
            assert_eq!(Scope::current().get("user_id"), None);
        })
        .await;
}

#[test]
fn closures_capture_the_scope_before_dispatch_and_return_their_result() {
    let request = Scope::current().with("request_id", "R1");
    let work = || Scope::current().get("request_id").unwrap().to_owned();
    let bound = request.run_sync(|| work.in_scope());
    assert_eq!(thread::spawn(bound).join().unwrap(), "R1");
    let expected = String::from("R1");
    thread::scope(|threads| {
        let check = || assert_eq!(Scope::current().get("request_id"), Some(expected.as_str()));
        threads.spawn(request.bind(check)).join().unwrap();
    });
    assert!(Scope::current().get("request_id").is_none());
}

#[tokio::test]
async fn streams_restore_the_consumer_scope_on_pending_items_and_drop() {
    struct Chunks(bool);

    impl Stream for Chunks {
        type Item = String;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<String>> {
            monotelemetry::event!("chunk.polled");
            if !self.0 {
                self.0 = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Some(Scope::current().get("request_id").unwrap().to_owned()))
        }
    }

    impl Drop for Chunks {
        fn drop(&mut self) {
            monotelemetry::event!("stream.dropped");
        }
    }

    let events = MemorySink::new();
    let scope = Emitter::builder().sink(events.clone()).build().scope();
    let mut chunks = scope
        .with("request_id", "R1")
        .run_sync(|| Chunks(false).in_scope());
    scope
        .with("request_id", "R2")
        .bind(async move {
            assert_eq!(chunks.next().await.as_deref(), Some("R1"));
            assert_eq!(Scope::current().get("request_id"), Some("R2"));
            drop(chunks);
            assert_eq!(Scope::current().get("request_id"), Some("R2"));
        })
        .await;
    let events = events.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].name, "stream.dropped");
    for event in events {
        assert_eq!(event.context.get("request_id"), Some("R1"));
    }
}
