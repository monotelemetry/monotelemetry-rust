# monotelemetry-value

Use `Value` to read or edit a JSON field before a sink writes it. Applications can import the same types from `monotelemetry::event`.

```rust
use monotelemetry_value::Value;

let mut file: Value = [("id", 42.into()), ("token", "secret".into())].into_iter().collect();
if let Value::Object(fields) = &mut file {
    fields.retain(|key, _| key == "id");
}
assert_eq!(file["id"], 42);
assert!(file.get("token").is_none());
```

The default `capture` feature provides `to_value` for Serde inputs. Disable default features to use the value types without the JSON parser.
