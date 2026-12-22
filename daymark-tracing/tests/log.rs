use daymark::Emitter;
use daymark::MemorySink;
use daymark_tracing::Level;
use daymark_tracing::Translator;
use log::Log as _;
use tracing_log::LogTracer;
use tracing_subscriber::layer::SubscriberExt as _;

#[test]
fn log_records_have_the_same_name_and_fields_through_either_route() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .sink_if(|name| name == "sqlx.pool", memory.clone())
        .build();
    let translator =
        Translator::new().filter(|target, level| target == "sqlx::pool" && level == Level::WARN);
    let subscriber = tracing_subscriber::registry().with(translator.layer());
    let direct = daymark_log::Translator::new();
    let forwarded = LogTracer::new();
    let record = log::Record::builder()
        .level(log::Level::Warn)
        .target("sqlx::pool")
        .module_path(Some("sqlx::pool::acquire"))
        .file(Some("pool.rs"))
        .line(Some(27))
        .args(format_args!("connection lost"))
        .build();
    tracing::subscriber::with_default(subscriber, || {
        emitter.context().with("request", "req-1").run(|| {
            direct.log(&record);
            assert!(forwarded.enabled(record.metadata()));
            forwarded.log(&record);
            let other = log::Record::builder()
                .level(log::Level::Warn)
                .target("http")
                .build();
            forwarded.log(&other);
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].name, "sqlx.pool");
    assert_eq!(events[1].name, events[0].name);
    assert_eq!(events[1].context.get("request"), Some("req-1"));
    assert_eq!(events[1].body, events[0].body);
    assert_eq!(events[1].body["message"], "connection lost");
    assert_eq!(events[1].body["callsite"]["line"], 27);
}

#[test]
fn a_custom_sink_reads_the_same_scalar_types_from_all_three_sources() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct Check(Arc<AtomicUsize>);

    impl daymark::Sink for Check {
        fn emit(&self, event: &daymark::Event<'_>) {
            assert_eq!(event.name, "db.query");
            assert_eq!(event.body.get("rows").unwrap().as_u64(), Some(7));
            assert_eq!(event.body.get("cached").unwrap().as_bool(), Some(true));
            assert_eq!(event.body.get("cost").unwrap().as_f64(), Some(0.125));
            assert_eq!(event.body.get("status").unwrap().as_str(), Some("ok"));
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let count = Arc::new(AtomicUsize::new(0));
    let emitter = Emitter::builder().sink(Check(count.clone())).build();
    let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    tracing::subscriber::with_default(subscriber, || {
        emitter.context().run(|| {
            daymark::event!("db.query", rows = 7u64, cached = true, cost = 0.125, status = "ok");
            tracing::info!(target: "db::query", rows = 7u64, cached = true, cost = 0.125, status = "ok");
            let entries = [
                ("rows", log::kv::Value::from(7u64)),
                ("cached", log::kv::Value::from(true)),
                ("cost", log::kv::Value::from(0.125)),
                ("status", log::kv::Value::from("ok")),
            ];
            daymark_log::Translator::new().log(
                &log::Record::builder()
                    .level(log::Level::Info)
                    .target("db::query")
                    .key_values(&entries)
                    .build(),
            );
        });
    });
    assert_eq!(count.load(Ordering::Relaxed), 3);
}
