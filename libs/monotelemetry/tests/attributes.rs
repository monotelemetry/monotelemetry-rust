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

use std::fmt;
use std::future::Future;
use std::future::pending;
use std::rc::Rc;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::event;
use monotelemetry::scope;
use monotelemetry_test::Recorder;
use tokio::sync::oneshot;

struct FileId(u64);

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "F{}", self.0)
    }
}

struct File {
    id: FileId,
}

#[test]
fn scope_borrows_display_values_and_restores_the_parent_on_error() {
    #[scope(project_id = "default", project_id, "file.id" = file.id)]
    fn save(project_id: String, file: File) -> Result<(), FileId> {
        event!("file.rejected", project_id);
        Err(file.id)
    }

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let _emitter = Scope::bind(app);
    let _parent = Scope::bind(Context::current().with("project_id", "outer"));
    let file = File { id: FileId(42) };
    assert_eq!(save("P7".into(), file).unwrap_err().0, 42);
    event!("request.finished");

    let events = events.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].context.get("project_id"), Some("P7"));
    assert_eq!(events[0].context.get("file.id"), Some("F42"));
    assert_eq!(events[0].body.get("project_id").unwrap(), "P7");
    assert_eq!(events[1].context.get("project_id"), Some("outer"));
    assert_eq!(events[1].context.get("file.id"), None);
}

#[tokio::test]
async fn async_scope_inherits_at_first_poll_and_covers_cancellation() {
    struct Cleanup;
    impl Drop for Cleanup {
        fn drop(&mut self) {
            event!("index.cancelled");
        }
    }

    #[scope(file_id)]
    async fn index(file_id: FileId, ready: oneshot::Sender<()>) {
        let _cleanup = Cleanup;
        ready.send(()).unwrap();
        pending::<()>().await;
    }

    let (ready, started) = oneshot::channel();
    let work = index(FileId(42), ready);
    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let task = tokio::spawn(
        work.in_scope(
            Scope::current()
                .with(app)
                .with(Context::current().with("request_id", "R1")),
        ),
    );
    started.await.unwrap();
    assert_eq!(Context::current().get("file_id"), None);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let events = events.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].context.get("file_id"), Some("F42"));
    assert_eq!(events[0].context.get("request_id"), Some("R1"));
}

trait Label {
    async fn label(&self, cached: bool) -> Box<dyn fmt::Display>;
}

impl Label for File {
    #[scope(file_id = self.id)]
    async fn label(&self, cached: bool) -> Box<dyn fmt::Display> {
        if cached {
            return Box::new("cached");
        }
        tokio::task::yield_now().await;
        Box::new(Context::current().get("file_id").unwrap().to_owned())
    }
}

#[tokio::test]
async fn native_async_trait_keeps_the_declared_return_type() {
    let file = File { id: FileId(42) };
    assert_eq!(file.label(true).await.to_string(), "cached");
    assert_eq!(file.label(false).await.to_string(), "F42");
    assert_eq!(Context::current().get("file_id"), None);
}

#[async_trait::async_trait]
trait Index {
    async fn index(&self, request: (String, u64)) -> u64;
}

#[async_trait::async_trait]
impl Index for File {
    #[tracing::instrument(skip(self))]
    #[scope(file_id = self.id, project_id)]
    async fn index(&self, (project_id, pages): (String, u64)) -> u64 {
        tokio::task::yield_now().await;
        event!("file.indexed", pages);
        pages
    }
}

#[async_trait::async_trait(?Send)]
trait Read {
    async fn read(&self, project_id: Rc<str>);
}

#[async_trait::async_trait(?Send)]
impl Read for File {
    #[scope(file_id = self.id, project_id)]
    async fn read(&self, project_id: Rc<str>) {
        tokio::task::yield_now().await;
        event!("file.read");
    }
}

#[tokio::test]
async fn boxed_trait_futures_keep_independent_scopes_across_yields() {
    let file = File { id: FileId(42) };
    let indexer: &dyn Index = &file;
    let reader: &dyn Read = &file;
    let index = indexer.index(("P1".into(), 3));
    let read = reader.read("P2".into());
    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    async {
        let (pages, ()) = tokio::join!(index, read);
        assert_eq!(pages, 3);
        assert_eq!(Context::current().get("file_id"), None);
    }
    .bind(app)
    .await;

    let mut events = events.take();
    events.sort_by_key(|event| event.name);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].context.get("project_id"), Some("P1"));
    assert_eq!(events[1].context.get("project_id"), Some("P2"));
    for event in events {
        assert_eq!(event.context.get("file_id"), Some("F42"));
    }
}

#[tokio::test]
async fn future_factories_bind_the_entry_values_during_creation_and_polling() {
    #[scope(id)]
    fn dispatch(id: u64) -> impl Future<Output = u64> + Send {
        event!("work.created");
        let id = id + 1;
        async move {
            tokio::task::yield_now().await;
            event!("work.polled");
            id
        }
    }

    #[scope(id)]
    fn assigned(id: u64) -> impl Future<Output = ()> {
        event!("work.created");
        let work = async { event!("work.polled") };
        std::future::IntoFuture::into_future(work)
    }

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let parent = Scope::current().with(app).with(
        Context::current()
            .with("id", "outer")
            .with("request_id", "R1"),
    );
    let (first, second) = {
        let _guard = parent.enter();
        let tasks = (dispatch(42).in_current_scope(), assigned(43));
        assert_eq!(Context::current().get("id"), Some("outer"));
        tasks
    };
    assert_eq!(tokio::spawn(first).await.unwrap(), 43);
    let assigned_events = Recorder::default();
    let worker = Emitter::builder().sink(assigned_events.clone()).build();
    second.bind(worker).await;
    assert_eq!(Context::current().get("id"), None);
    let events = events.take();
    assert_eq!(events.len(), 3);
    let assigned = assigned_events.take();
    assert_eq!(assigned.len(), 1);
    assert_eq!(assigned[0].name, "work.polled");
    for (event, id) in events.iter().chain(&assigned).zip(["42", "43", "42", "43"]) {
        assert_eq!(event.context.get("id"), Some(id));
        assert_eq!(event.context.get("request_id"), Some("R1"));
    }
}
