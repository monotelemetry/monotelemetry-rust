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

use std::io;
use std::sync::mpsc;
use std::time::Duration;

use monotelemetry::Emitter;
use monotelemetry::NameFilterSink;
use monotelemetry::Scope;
use monotelemetry_batch::Batch;
use tokio::time::timeout;

#[test]
fn delivers_on_interval_and_on_last_drop_without_a_runtime() {
    let (sent, received) = mpsc::channel();
    let batch = Batch::new("test-writer", move |events| {
        assert!(Scope::current_if_enabled().is_none());
        sent.send(events.to_vec()).unwrap();
        Ok(())
    })
    .unwrap();
    let scope = Emitter::builder()
        .source("service", "comments")
        .sink(batch)
        .build()
        .scope()
        .with("user_id", "U7");
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.posted", mentions = 2);
    }
    let rows = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(rows[0].name, "comment.posted");
    assert_eq!(rows[0].source["service"], "comments");
    assert_eq!(rows[0].context.get("user_id"), Some("U7"));
    assert_eq!(rows[0].body["mentions"], 2);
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
    let batch = Batch::new("test-writer", |events| match events[0].name.as_str() {
        "comment.posted" => Err(io::Error::other("rejected")),
        "comment.indexed" => Ok(()),
        _ => Err(io::ErrorKind::TimedOut.into()),
    })
    .unwrap();
    let emitter = Emitter::builder().sink(batch.clone()).build();
    monotelemetry::event!(emitter, "comment.posted");
    assert!(
        batch
            .flush()
            .await
            .unwrap_err()
            .to_string()
            .contains("rejected")
    );
    monotelemetry::event!(emitter, "comment.indexed");
    batch.flush().await.unwrap();
    monotelemetry::event!(emitter, "comment.deleted");
    let other = batch.clone();
    let (a, b) = tokio::join!(batch.shutdown(), other.shutdown());
    assert_eq!(a.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(b.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(
        batch.flush().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn slow_writer_bounds_the_queue_and_drains_after_cancelled_shutdown() {
    let (sent, received) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let mut blocked = true;
    let batch = Batch::new("test-writer", move |events| {
        if !blocked {
            assert!(events.len() <= 256);
            for event in events {
                assert!(event.body["i"].as_u64().unwrap() < 2048);
            }
        }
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
        for i in 0..2049 {
            monotelemetry::event!("comment.indexed", i);
        }
    }
    let limit = Duration::from_millis(20);
    assert!(timeout(limit, batch.flush()).await.is_err());
    assert!(timeout(limit, batch.shutdown()).await.is_err());
    resume.send(()).unwrap();
    let result = timeout(Duration::from_secs(5), batch.shutdown())
        .await
        .unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(
        error
            .to_string()
            .contains("1 dropped because the queue was full")
    );
    assert_eq!(received.try_iter().sum::<usize>(), 2048);
}

#[tokio::test]
async fn emitter_drains_all_outputs_after_a_failure() {
    let (sent, received) = mpsc::channel();
    let bad = Batch::new("bad", |_| Err(io::Error::other("rejected"))).unwrap();
    let good = Batch::new("good", move |events| {
        sent.send(events[0].name.clone()).unwrap();
        Ok(())
    })
    .unwrap();
    let app = Emitter::builder()
        .sink(bad)
        .sink(NameFilterSink::new(good.clone(), |_| true))
        .build();
    monotelemetry::event!(app, "comment.posted");
    assert!(
        app.flush()
            .await
            .unwrap_err()
            .to_string()
            .contains("rejected")
    );
    assert_eq!(received.try_recv().unwrap(), "comment.posted");
    monotelemetry::event!(app, "comment.indexed");
    assert!(
        app.shutdown()
            .await
            .unwrap_err()
            .to_string()
            .contains("rejected")
    );
    assert_eq!(received.try_recv().unwrap(), "comment.indexed");
    assert_eq!(
        good.flush().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn reports_rejections_and_write_errors_together_once() {
    let batch = Batch::new("test-writer", |_| Err(io::ErrorKind::TimedOut.into())).unwrap();
    let copy = batch.clone();
    let app = Emitter::builder()
        .sink(monotelemetry::FnSink::new(move |event| {
            copy.emit_checked(event, |row| row.name != "invalid");
            Ok(())
        }))
        .build();
    monotelemetry::event!(app, "invalid");
    monotelemetry::event!(app, "valid");
    let error = batch.flush().await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let message = error.to_string();
    assert!(message.contains("1 invalid"));
    assert!(message.contains("unconfirmed writes: 1"));
    batch.shutdown().await.unwrap();
}
