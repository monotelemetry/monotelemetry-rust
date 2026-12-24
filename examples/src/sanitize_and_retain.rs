use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Fields;
use monotelemetry::MemorySink;
use monotelemetry::Sink;

struct Redact<S>(S);

impl<S: Sink> Sink for Redact<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if event.body.get("authorization").is_none() {
            self.0.emit(event);
            return;
        }
        let mut fields: Vec<_> = event.body.iter().collect();
        for (key, value) in &mut fields {
            if *key == "authorization" {
                *value = "[REDACTED]".into();
            }
        }
        self.0.emit(&Event {
            body: Fields(&fields),
            ..*event
        });
    }
}

fn main() {
    let all = MemorySink::new();
    let audit = MemorySink::new();
    let emitter = Emitter::builder()
        .source("service", "billing")
        .sink(Redact(all.clone()))
        .sink(Redact(
            audit.clone().filter_name(|name| name == "payment.finished"),
        ))
        .build();
    emitter.scope().with("order_id", "ord-42").run_sync(|| {
        monotelemetry::event!("payment.retry", level = "warn", attempt = 2);
        monotelemetry::event!(
            "payment.finished",
            outcome = "ok",
            authorization = "private"
        );
    });
    let events = all.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].body["authorization"], "[REDACTED]");
    assert_eq!(audit.take(), events[1..]);
    for event in events {
        println!("{}", serde_json::to_string(&event).unwrap());
    }
}
