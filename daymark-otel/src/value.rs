use std::fmt;
use std::fmt::Write as _;
use std::mem;

use daymark::ValueVisitor;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::ArrayValue;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::KeyValueList;
use opentelemetry_proto::tonic::common::v1::any_value::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureError {
    Oversize,
    Invalid,
}

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Oversize => f.write_str("exceeded size limits"),
            Self::Invalid => f.write_str("could not be serialized"),
        }
    }
}

impl std::error::Error for CaptureError {}

impl serde::ser::Error for CaptureError {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}

pub fn attribute(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(value),
        ..Default::default()
    }
}

pub fn string(text: impl Into<String>) -> AnyValue {
    AnyValue {
        value: Some(Value::StringValue(text.into())),
    }
}

#[derive(Default)]
pub struct Capture {
    value: AnyValue,
    remaining: usize,
    formatted: String,
    overflow: bool,
    pub nested_bytes: usize,
}

impl Capture {
    pub fn new(limit: usize) -> Self {
        Self {
            remaining: limit,
            ..Self::default()
        }
    }

    pub fn read(&mut self, value: daymark::Value<'_>) -> Result<AnyValue, CaptureError> {
        let remaining = self.remaining;
        let nested_bytes = self.nested_bytes;
        match value.visit(self) {
            Ok(()) => Ok(mem::take(&mut self.value)),
            Err(CaptureError::Invalid) => {
                self.value = AnyValue::default();
                self.remaining = remaining;
                self.nested_bytes = nested_bytes;
                Ok(AnyValue::default())
            }
            Err(error) => Err(error),
        }
    }

    fn push(&mut self, value: AnyValue) {
        match &mut self.value.value {
            Some(Value::ArrayValue(array)) => array.values.push(value),
            Some(Value::KvlistValue(object)) => {
                object.values.last_mut().unwrap().value = Some(value)
            }
            _ => self.value = value,
        }
    }

    fn reserve(&mut self, len: usize) -> Result<(), CaptureError> {
        self.remaining = self
            .remaining
            .checked_sub(len)
            .ok_or(CaptureError::Oversize)?;
        Ok(())
    }

    fn key(&mut self, key: String) -> Result<(), CaptureError> {
        let Some(Value::KvlistValue(object)) = &mut self.value.value else {
            return Err(CaptureError::Invalid);
        };
        object.values.push(KeyValue {
            key,
            ..Default::default()
        });
        Ok(())
    }
}

impl fmt::Write for Capture {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.reserve(text.len()).is_err() {
            self.overflow = true;
            return Err(fmt::Error);
        }
        self.formatted.push_str(text);
        Ok(())
    }
}

impl ValueVisitor for Capture {
    type Error = CaptureError;
    type State = AnyValue;

    fn max_depth(&self) -> u8 {
        24
    }

    fn visit_null(&mut self) -> Result<(), CaptureError> {
        self.push(AnyValue::default());
        Ok(())
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), CaptureError> {
        self.push(AnyValue {
            value: Some(Value::BoolValue(value)),
        });
        Ok(())
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), CaptureError> {
        self.push(AnyValue {
            value: Some(Value::IntValue(value)),
        });
        Ok(())
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), CaptureError> {
        match i64::try_from(value) {
            Ok(n) => self.visit_i64(n),
            Err(_) => self.visit_str(&value.to_string()),
        }
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), CaptureError> {
        self.push(AnyValue {
            value: Some(Value::DoubleValue(value)),
        });
        Ok(())
    }

    fn visit_str(&mut self, text: &str) -> Result<(), CaptureError> {
        self.reserve(text.len())?;
        self.push(string(text));
        Ok(())
    }

    fn visit_fmt(&mut self, args: fmt::Arguments<'_>, key: bool) -> Result<(), CaptureError> {
        let result = self.write_fmt(args);
        if self.overflow {
            return Err(CaptureError::Oversize);
        }
        let text = mem::take(&mut self.formatted);
        result.map_err(|_| CaptureError::Invalid)?;
        if key {
            return self.key(text);
        }
        self.push(string(text));
        Ok(())
    }

    fn visit_seq_start(&mut self, len: Option<usize>) -> Result<AnyValue, CaptureError> {
        let values = Vec::with_capacity(len.unwrap_or_default().min(256));
        let array = Value::ArrayValue(ArrayValue { values });
        Ok(mem::replace(
            &mut self.value,
            AnyValue { value: Some(array) },
        ))
    }

    fn visit_seq_end(&mut self, parent: AnyValue) -> Result<(), CaptureError> {
        let child = mem::replace(&mut self.value, parent);
        self.nested_bytes += match &child.value {
            Some(Value::ArrayValue(array)) => array.values.capacity() * size_of::<AnyValue>(),
            Some(Value::KvlistValue(object)) => object.values.capacity() * size_of::<KeyValue>(),
            _ => return Err(CaptureError::Invalid),
        };
        self.push(child);
        Ok(())
    }

    fn visit_map_start(&mut self, len: Option<usize>) -> Result<AnyValue, CaptureError> {
        let values = Vec::with_capacity(len.unwrap_or_default().min(256));
        let object = Value::KvlistValue(KeyValueList { values });
        Ok(mem::replace(
            &mut self.value,
            AnyValue {
                value: Some(object),
            },
        ))
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), CaptureError> {
        self.reserve(key.len())?;
        self.key(key.to_owned())
    }

    fn visit_map_end(&mut self, parent: AnyValue) -> Result<(), CaptureError> {
        self.visit_seq_end(parent)
    }
}
