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

use std::future::Future;
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::sync::mpsc;
use std::task;
use std::task::Waker;
use std::thread;
use std::time::Duration;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::MapSink;
use monotelemetry_batch::Batch;
use monotelemetry_batch::QueueConfig;
use tokio::time::timeout;

#[test]
fn delivers_on_interval_and_on_last_drop_without_a_runtime() {
    let (sent, received) = mpsc::channel();
    let batch = Batch::new("test-writer", move |events| {
        sent.send(events.to_vec()).unwrap();
        Ok(())
    })
    .unwrap();
    let scope = {
        let emitter = Emitter::builder()
            .source("service", "comments")
            .sink(batch)
            .build();
        Scope::current()
            .with(&emitter)
            .with(Context::current().with("user_id", "U7"))
    };
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.posted", mentions = 2);
    }
    let rows = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(rows[0].name, "comment.posted");
    assert_eq!(rows[0].source.get("service").unwrap(), "comments");
    assert_eq!(rows[0].context.get("user_id"), Some("U7"));
    assert_eq!(rows[0].body.get("mentions").unwrap(), 2);
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.indexed");
    }
    drop(scope);
    let rows = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(rows[0].name, "comment.indexed");
    assert!(matches!(
        received.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    ));
}

#[tokio::test]
async fn reports_each_write_failure_and_keeps_accepting_events() {
    let (sent, received) = mpsc::channel();
    let batch = Batch::new("test-writer", move |events| {
        sent.send(events[0].name.clone()).unwrap();
        match events[0].name.as_ref() {
            "comment.posted" => Err(io::Error::other("rejected")),
            "comment.indexed" => Ok(()),
            _ => Err(io::ErrorKind::TimedOut.into()),
        }
    })
    .unwrap();
    let emitter = Emitter::builder().sink(batch.clone()).build();
    monotelemetry::event!(emitter, "comment.posted");
    batch.flush().await;
    monotelemetry::event!(emitter, "comment.indexed");
    batch.flush().await;
    monotelemetry::event!(emitter, "comment.deleted");
    let other = batch.clone();
    tokio::join!(batch.shutdown(), other.shutdown());
    batch.flush().await;
    assert_eq!(received.try_recv().unwrap(), "comment.posted");
    assert_eq!(received.try_recv().unwrap(), "comment.indexed");
    assert_eq!(received.try_recv().unwrap(), "comment.deleted");
}

#[tokio::test]
async fn size_budget_includes_the_active_batch_and_releases_it_after_failure() {
    let (sent, received) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let limits = QueueConfig {
        max_queue_size: 8,
        max_buffered_bytes: 4096,
    };
    let batch = Batch::with_queue("bytes", limits, move |events| {
        for event in events {
            sent.send(event.name.clone()).unwrap();
        }
        if events[0].name == "first" {
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    })
    .unwrap();
    let emitter = Emitter::builder().sink(batch.clone()).build();
    let text = "a".repeat(2500);
    monotelemetry::event!(emitter, "first", text = &text);
    assert_eq!(
        received.recv_timeout(Duration::from_secs(5)).unwrap(),
        "first"
    );
    monotelemetry::event!(emitter, "second", text = &text);
    monotelemetry::event!(
        emitter,
        "large",
        value = std::collections::BTreeMap::from([("data", "b".repeat(4096))])
    );
    resume.send(()).unwrap();
    batch.flush().await;
    monotelemetry::event!(emitter, "after_failure", text);
    batch.shutdown().await;
    assert_eq!(received.try_recv().unwrap(), "after_failure");
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn slow_writer_bounds_the_queue_and_drains_after_cancelled_shutdown() {
    let (sent, received) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let mut blocked = true;
    let batch = Batch::new("test-writer", move |events| {
        sent.send(events.len()).unwrap();
        if blocked {
            blocked = false;
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(())
    })
    .unwrap();
    let emitter = Emitter::builder().sink(batch.clone()).build();
    monotelemetry::event!(emitter, "comment.posted");
    assert_eq!(received.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
    {
        let _emitter = emitter.bind();
        for i in 0..8193 {
            monotelemetry::event!("comment.indexed", i);
        }
    }
    let limit = Duration::from_millis(20);
    assert!(timeout(limit, batch.flush()).await.is_err());
    assert!(timeout(limit, batch.shutdown()).await.is_err());
    resume.send(()).unwrap();
    timeout(Duration::from_secs(5), batch.shutdown())
        .await
        .unwrap();
    assert_eq!(received.try_iter().sum::<usize>(), 8192);
}

#[tokio::test]
async fn writers_finish_independently_after_a_failure() {
    let (sent, received) = mpsc::channel();
    let bad = Batch::new("bad", |_| Err(io::Error::other("rejected"))).unwrap();
    let good = Batch::new("good", move |events| {
        sent.send(events[0].name.clone()).unwrap();
        Ok(())
    })
    .unwrap();
    let app = Emitter::builder()
        .sink(bad.clone())
        .sink(FilterSink::by_name(good.clone(), |_| true))
        .build();
    monotelemetry::event!(app, "comment.posted");
    tokio::join!(bad.flush(), good.flush());
    assert_eq!(received.try_recv().unwrap(), "comment.posted");
    monotelemetry::event!(app, "comment.indexed");
    tokio::join!(bad.shutdown(), good.shutdown());
    assert_eq!(received.try_recv().unwrap(), "comment.indexed");
}

#[tokio::test]
async fn reports_rejections_and_write_errors_once_on_stderr() {
    if std::env::var_os("MTEL_DIAGNOSTIC_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "reports_rejections_and_write_errors_once_on_stderr",
            ])
            .env("MTEL_DIAGNOSTIC_CHILD", "1")
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert_eq!(text.matches("test-writer dropped an oversized").count(), 1);
        assert_eq!(text.matches("test-writer batch write failed").count(), 1);
        assert!(text.contains("timed out"));
        assert!(text.contains("[batch size: 2]"));
        assert!(text.contains("sink is closed"));
        assert!(text.contains("custom batch write failed"));
        assert!(!text.contains("private data"));
        return;
    }
    let batch = Batch::with_queue(
        "test-writer",
        QueueConfig {
            max_buffered_bytes: 4096,
            ..QueueConfig::default()
        },
        |_| Err(io::ErrorKind::TimedOut.into()),
    )
    .unwrap();
    let app = Emitter::builder().sink(batch.clone()).build();
    for _ in 0..2 {
        monotelemetry::event!(app, "large", data = "x".repeat(4096));
    }
    monotelemetry::event!(app, "valid");
    monotelemetry::event!(app, "valid");
    batch.flush().await;
    monotelemetry::event!(app, "valid");
    batch.shutdown().await;
    batch.emit(Event {
        time: 0,
        name: "closed".into(),
        body: Default::default(),
        source: Default::default(),
        context: Default::default(),
    });
    let custom = Batch::new("custom", |_| Err(io::Error::other("private data"))).unwrap();
    let app = Emitter::builder().sink(custom.clone()).build();
    monotelemetry::event!(app, "valid");
    custom.shutdown().await;
}

#[tokio::test]
async fn mapped_and_direct_emitters_share_the_writer_until_the_application_closes_it() {
    for mapped_first in [true, false] {
        let (sent, received) = mpsc::channel();
        let batch = Batch::new("mapped", move |events| {
            for event in events {
                sent.send((
                    event.name.clone(),
                    event.body.get("seq").unwrap().as_u64().unwrap(),
                ))
                .unwrap();
            }
            Ok(())
        })
        .unwrap();
        let direct = Emitter::builder().sink(batch.clone()).build();
        let selected = FilterSink::by_name(batch.clone(), |name| name == "stored");
        let with_sequence = FilterSink::by_event(selected, |event| event.body.get("seq").is_some());
        let mapped = Emitter::builder()
            .sink(MapSink::new(with_sequence, |mut event| {
                event.name = "stored".into();
                event
            }))
            .build();

        monotelemetry::event!(mapped, "ignored");
        monotelemetry::event!(mapped, "input", seq = 1);
        batch.flush().await;
        assert_eq!(received.try_recv().unwrap(), ("stored".into(), 1));

        let (first, last, first_name, last_name) = if mapped_first {
            (&mapped, &direct, "stored", "input")
        } else {
            (&direct, &mapped, "input", "stored")
        };
        monotelemetry::event!(first, "input", seq = 2);
        batch.flush().await;
        assert_eq!(received.try_recv().unwrap(), (first_name.into(), 2));
        monotelemetry::event!(last, "input", seq = 3);
        batch.shutdown().await;
        assert_eq!(received.try_recv().unwrap(), (last_name.into(), 3));
        assert!(matches!(
            received.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }
}

#[tokio::test]
async fn wrapped_outputs_share_a_writer_and_suppress_recursive_events() {
    struct Wrapped(Batch);

    impl Sink for Wrapped {
        fn emit(&self, event: Event) {
            self.0.emit(event);
        }
    }

    let (sent, received) = mpsc::channel();
    let nested = sent.clone();
    let audit = Batch::new("audit", move |events| {
        for event in events {
            nested.send(event.name.clone()).unwrap();
        }
        Ok(())
    })
    .unwrap();
    let audit = Emitter::builder().sink(audit).build();
    let caller = thread::current().id();
    let writer = Batch::with_setup("shared", QueueConfig::default(), move || {
        let worker = thread::current().id();
        assert_ne!(worker, caller);
        monotelemetry::event!(audit, "writer.setup");
        Ok(move |events: &[Event]| {
            assert_eq!(thread::current().id(), worker);
            monotelemetry::event!(audit, "writer.flush");
            for event in events {
                sent.send(event.name.clone()).unwrap();
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    let routes: Vec<Box<dyn Sink>> = vec![
        Box::new(FilterSink::by_name(Wrapped(writer.clone()), |name| {
            name == "file.saved"
        })),
        Box::new(FilterSink::by_name(Wrapped(writer.clone()), |name| {
            name == "file.indexed"
        })),
    ];
    let outputs: Arc<dyn Sink> = Arc::new(routes);
    let app = Emitter::builder().sink(outputs.clone()).build();
    let other = Emitter::builder().sink(outputs).build();
    monotelemetry::event!(other, "file.saved");
    drop(other);
    writer.flush().await;
    assert_eq!(received.try_recv().unwrap(), "file.saved");
    monotelemetry::event!(app, "file.indexed");
    let copy = writer.clone();
    tokio::join!(copy.shutdown(), writer.shutdown());
    assert_eq!(received.try_recv().unwrap(), "file.indexed");
    assert!(matches!(
        received.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    ));
}

#[test]
fn cancelling_setup_releases_the_writer() {
    let (resume, gate) = mpsc::channel();
    let (sent, received) = mpsc::channel();
    {
        let mut setup = pin!(Batch::with_setup(
            "cancelled",
            QueueConfig::default(),
            move || {
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(move |_: &[Event]| {
                    sent.send(()).unwrap();
                    Ok(())
                })
            }
        ));
        assert!(
            setup
                .as_mut()
                .poll(&mut task::Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    resume.send(()).unwrap();
    assert!(matches!(
        received.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    ));
}

#[tokio::test]
async fn shutdown_drains_a_full_queue_while_a_flush_is_parked() {
    let (sent, received) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let batch = Batch::with_queue(
        "parked",
        QueueConfig {
            max_queue_size: 1,
            ..Default::default()
        },
        move |events| {
            sent.send(events[0].name.clone()).unwrap();
            if events[0].name == "first" {
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            Ok(())
        },
    )
    .unwrap();
    let app = Emitter::builder().sink(batch.clone()).build();
    monotelemetry::event!(app, "first");
    assert_eq!(
        received.recv_timeout(Duration::from_secs(5)).unwrap(),
        "first"
    );
    monotelemetry::event!(app, "second");
    let mut flush = pin!(batch.flush());
    assert!(
        flush
            .as_mut()
            .poll(&mut task::Context::from_waker(Waker::noop()))
            .is_pending()
    );
    resume.send(()).unwrap();
    timeout(Duration::from_secs(5), batch.shutdown())
        .await
        .unwrap();
    assert_eq!(received.try_recv().unwrap(), "second");
    flush.await;
}
