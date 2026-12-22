use daymark::Context;
use daymark::Emitter;
use daymark::MemorySink;
use daymark::SetGlobalEmitterError;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_emitter_is_only_used_outside_explicit_scopes() {
    assert!(Context::current_if_enabled().is_none());
    let global = MemorySink::new();
    let app = Emitter::builder()
        .resource("service", "api")
        .sink(global.clone())
        .build();
    let local = MemorySink::new();
    let scoped = Emitter::builder()
        .sink_if(|name| name == "setup", local.clone())
        .build();
    scoped.context().with("request_id", "setup").run(|| {
        app.install().unwrap();
        assert_eq!(scoped.install(), Err(SetGlobalEmitterError));
        daymark::event!("excluded.by.local");
        daymark::event!("setup", level = "warn");
    });

    daymark::event!("startup", level = "info");
    let request = Context::current().with("request_id", "q42");
    request
        .bind(async {
            tokio::spawn(async { daymark::event!("background", level = "info") })
                .await
                .unwrap();
            std::thread::spawn(|| daymark::event!("thread"))
                .join()
                .unwrap();
            Context::default().run(|| {
                assert!(Context::current_if_enabled().is_none());
                daymark::event!("suppressed", level = "error");
            });
            daymark::event!("request");
        })
        .await;
    daymark::event!("shutdown", level = "info");

    let events = local.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "setup");
    assert_eq!(events[0].context.get("request_id"), Some("setup"));
    let events = global.take();
    assert_eq!(events.len(), 5);
    for (event, name) in
        events
            .iter()
            .zip(["startup", "background", "thread", "request", "shutdown"])
    {
        assert_eq!(event.name, name);
        assert_eq!(event.resource.get("service"), Some("api"));
        assert_eq!(
            event.context.get("request_id"),
            (name == "request").then_some("q42")
        );
    }
}
