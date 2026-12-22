use std::fmt;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::PoisonError;

use daymark::Event;
use daymark::ValueVisitor;
use prost::encoding::encoded_len_varint;
use serde::ser;

use crate::encode;
use crate::encode::CODE_FILE_KEY;
use crate::encode::CODE_LINE_KEY;
use crate::encode::Severity;
use crate::proto;

const POOL_MAX_BUFFERS: usize = 64;
const POOL_MAX_CACHED_CAP: usize = 8 * 1024;
pub(crate) const POOL_INIT_CAP: usize = 128;

const TAG_NULL: u8 = 0;
const TAG_FALSE: u8 = 1;
const TAG_TRUE: u8 = 2;
const TAG_I64: u8 = 3;
const TAG_U64: u8 = 4;
const TAG_F64: u8 = 5;
const TAG_STR: u8 = 6;
const TAG_SEQ_START: u8 = 7;
const TAG_SEQ_END: u8 = 8;
const TAG_MAP_START: u8 = 9;
const TAG_MAP_END: u8 = 10;
const TAG_MAP_KEY: u8 = 11;
const TAG_CALLSITE: u8 = 12;

pub(crate) struct BufferPool {
    buffers: Mutex<Vec<Vec<u8>>>,
}

impl BufferPool {
    pub(crate) const fn new() -> Self {
        Self {
            buffers: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn checkout(&self) -> Vec<u8> {
        let mut guard = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(POOL_INIT_CAP))
    }

    pub(crate) fn recycle(&self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 || buf.capacity() > POOL_MAX_CACHED_CAP {
            return;
        }
        buf.clear();
        let mut guard = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() < POOL_MAX_BUFFERS {
            guard.push(buf);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CaptureError {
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

impl ser::Error for CaptureError {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}

pub(crate) fn capture_event_frame(
    event: &Event<'_>,
    buf: &mut Vec<u8>,
    res_len: usize,
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
) -> Result<(usize, Option<Severity>), CaptureError> {
    buf.clear();
    let check = |len| {
        if len > max_single_event_bytes
            || proto::standalone_logs_batch_len(res_len, len) > max_batch_bytes
        {
            return Err(CaptureError::Oversize);
        }
        Ok(())
    };

    let mut size = if encode::clamp_timestamp_nanos(event.ts) != 0 {
        9
    } else {
        0
    };
    if !event.name.is_empty() {
        size += proto::ld_field_len(12, event.name.len());
    }
    let (trace_id, span_id, flags) = encode::promoted_trace_context(event.context);
    if trace_id.is_some() {
        size += 18;
    }
    if span_id.is_some() {
        size += 10;
    }
    if flags.unwrap_or(0) != 0 {
        size += 5;
    }
    check(size)?;

    let mut writer = FrameWriter {
        buf,
        limit: max_single_event_bytes
            .min(max_batch_bytes)
            .saturating_add(16),
        depth: 0,
        size: Size::default(),
        overflow: false,
    };
    writer.text(event.name)?;
    let mut promoted_callsite = false;
    let mut severity = None;
    for (key, value) in event.body.unique() {
        let field_start = writer.buf.len();
        writer.text(key)?;
        let start = writer.buf.len();
        match value.visit(&mut writer) {
            Ok(()) => {}
            Err(CaptureError::Invalid) => {
                writer.buf.truncate(start);
                writer.depth = 0;
                writer.visit_null()?;
            }
            Err(CaptureError::Oversize) => return Err(CaptureError::Oversize),
        }
        let len = writer.size.bytes;
        let tag = writer.buf[start];
        let field_len = if key == "level"
            && tag == TAG_STR
            && let Some(parsed) = FrameReader::new(&writer.buf[start + 1..])
                .text()
                .and_then(Severity::parse)
        {
            severity = Some(parsed);
            writer.buf.truncate(field_start);
            2 + proto::ld_field_len(3, parsed.text().len())
        } else if key == "message" && tag == TAG_STR {
            proto::ld_field_len(5, len)
        } else if key == "callsite"
            && tag == TAG_MAP_START
            && event.body.get(CODE_FILE_KEY).is_none()
            && event.body.get(CODE_LINE_KEY).is_none()
            && let Some((file, line)) = FrameReader::new(&writer.buf[start + 1..]).callsite()
        {
            promoted_callsite = true;
            let len = proto::string_kv_len(6, CODE_FILE_KEY, file)
                + proto::kv_len(6, proto::key_len_bytes(CODE_LINE_KEY), uint_len(line));
            writer.buf[start] = TAG_CALLSITE;
            len
        } else {
            proto::kv_len(6, proto::key_len_bytes(key), len)
        };
        size = size.saturating_add(field_len);
        check(size)?;
    }
    for (key, value) in event.context.iter() {
        let skip = encode::skip_context_attr(
            event.body.get(key).is_some(),
            key,
            trace_id.is_some(),
            span_id.is_some(),
            flags.is_some(),
            promoted_callsite,
        );
        writer.byte(u8::from(skip))?;
        if !skip {
            size = size.saturating_add(proto::string_kv_len(6, key, value));
            check(size)?;
        }
    }
    Ok((size, severity))
}

#[inline]
fn uint_len(value: u64) -> usize {
    if i64::try_from(value).is_ok() {
        1 + encoded_len_varint(value)
    } else {
        proto::ld_field_len(1, value.ilog10() as usize + 1)
    }
}

#[derive(Default)]
struct Size {
    bytes: usize,
    key: Option<usize>,
}

struct FrameWriter<'a> {
    buf: &'a mut Vec<u8>,
    limit: usize,
    depth: usize,
    size: Size,
    overflow: bool,
}

impl fmt::Write for FrameWriter<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if self.buf.len().saturating_add(value.len()) > self.limit {
            self.overflow = true;
            return Err(fmt::Error);
        }
        self.buf.extend_from_slice(value.as_bytes());
        Ok(())
    }
}

impl FrameWriter<'_> {
    #[inline]
    fn byte(&mut self, value: u8) -> Result<(), CaptureError> {
        if self.buf.len() >= self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.push(value);
        Ok(())
    }

    #[inline]
    fn varint(&mut self, value: u64) -> Result<(), CaptureError> {
        if self.buf.len().saturating_add(encoded_len_varint(value)) > self.limit {
            return Err(CaptureError::Oversize);
        }
        prost::encoding::encode_varint(value, self.buf);
        Ok(())
    }

    #[inline]
    fn text(&mut self, value: &str) -> Result<(), CaptureError> {
        self.varint(value.len() as u64)?;
        if self.buf.len().saturating_add(value.len()) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.extend_from_slice(value.as_bytes());
        Ok(())
    }

    #[inline]
    fn finish_value(&mut self, len: usize) -> Result<(), CaptureError> {
        if self.depth == 0 {
            self.size.bytes = len;
            return Ok(());
        }
        let bytes = match self.size.key.take() {
            Some(key) => proto::kv_len(1, key, len),
            None => proto::ld_field_len(1, len),
        };
        self.size.bytes = self.size.bytes.saturating_add(bytes);
        if self.size.bytes > self.limit {
            return Err(CaptureError::Oversize);
        }
        Ok(())
    }

    fn start(&mut self, tag: u8) -> Result<Size, CaptureError> {
        self.byte(tag)?;
        self.depth += 1;
        Ok(std::mem::take(&mut self.size))
    }

    fn end(&mut self, tag: u8, field: u32, parent: Size) -> Result<(), CaptureError> {
        self.byte(tag)?;
        let len = proto::ld_field_len(field, self.size.bytes);
        self.depth -= 1;
        self.size = parent;
        self.finish_value(len)
    }
}

impl ValueVisitor for FrameWriter<'_> {
    type Error = CaptureError;
    type State = Size;

    fn max_depth(&self) -> u8 {
        encode::MAX_OTLP_VALUE_DEPTH
    }

    #[inline]
    fn visit_null(&mut self) -> Result<(), CaptureError> {
        self.byte(TAG_NULL)?;
        self.finish_value(0)
    }

    #[inline]
    fn visit_bool(&mut self, value: bool) -> Result<(), CaptureError> {
        self.byte(if value { TAG_TRUE } else { TAG_FALSE })?;
        self.finish_value(2)
    }

    #[inline]
    fn visit_i64(&mut self, value: i64) -> Result<(), CaptureError> {
        self.byte(TAG_I64)?;
        self.varint(((value << 1) ^ (value >> 63)) as u64)?;
        self.finish_value(1 + encoded_len_varint(value as u64))
    }

    #[inline]
    fn visit_u64(&mut self, value: u64) -> Result<(), CaptureError> {
        self.byte(TAG_U64)?;
        self.varint(value)?;
        self.finish_value(uint_len(value))
    }

    #[inline]
    fn visit_f64(&mut self, value: f64) -> Result<(), CaptureError> {
        self.byte(TAG_F64)?;
        if self.buf.len().saturating_add(8) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.extend_from_slice(&value.to_le_bytes());
        self.finish_value(9)
    }

    #[inline]
    fn visit_str(&mut self, value: &str) -> Result<(), CaptureError> {
        self.byte(TAG_STR)?;
        self.text(value)?;
        self.finish_value(proto::ld_field_len(1, value.len()))
    }

    fn visit_fmt(&mut self, args: fmt::Arguments<'_>, key: bool) -> Result<(), CaptureError> {
        if let Some(text) = args.as_str() {
            return if key {
                self.visit_map_key(text)
            } else {
                self.visit_str(text)
            };
        }
        self.byte(if key { TAG_MAP_KEY } else { TAG_STR })?;
        let start = self.buf.len();
        let result = self.write_fmt(args);
        if self.overflow {
            return Err(CaptureError::Oversize);
        }
        result.map_err(|_| CaptureError::Invalid)?;
        let end = self.buf.len();
        let len = end - start;
        let width = encoded_len_varint(len as u64);
        if end.saturating_add(width) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.resize(end + width, 0);
        self.buf.copy_within(start..end, start + width);
        prost::encoding::encode_varint(len as u64, &mut &mut self.buf[start..start + width]);
        if key {
            self.size.key = Some(if len == 0 {
                0
            } else {
                proto::ld_field_len(1, len)
            });
            Ok(())
        } else {
            self.finish_value(proto::ld_field_len(1, len))
        }
    }

    fn visit_seq_start(&mut self, _: Option<usize>) -> Result<Size, CaptureError> {
        self.start(TAG_SEQ_START)
    }

    fn visit_seq_end(&mut self, parent: Size) -> Result<(), CaptureError> {
        self.end(TAG_SEQ_END, 5, parent)
    }

    fn visit_map_start(&mut self, _: Option<usize>) -> Result<Size, CaptureError> {
        self.start(TAG_MAP_START)
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), CaptureError> {
        self.byte(TAG_MAP_KEY)?;
        self.text(key)?;
        self.size.key = Some(proto::key_len_bytes(key));
        Ok(())
    }

    fn visit_map_end(&mut self, parent: Size) -> Result<(), CaptureError> {
        self.end(TAG_MAP_END, 6, parent)
    }
}

pub enum Item<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(&'a str),
    Array,
    ArrayEnd,
    Object,
    ObjectEnd,
    Key(&'a str),
    Callsite(&'a str, u64),
}

pub struct FrameReader<'a> {
    buf: &'a [u8],
}

impl<'a> FrameReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    #[inline]
    fn varint(&mut self) -> Option<u64> {
        prost::encoding::decode_varint(&mut self.buf).ok()
    }

    pub fn text(&mut self) -> Option<&'a str> {
        let len = usize::try_from(self.varint()?).ok()?;
        std::str::from_utf8(self.buf.split_off(..len)?).ok()
    }

    fn callsite(&mut self) -> Option<(&'a str, u64)> {
        let mut file = None;
        let mut line = None;
        for _ in 0..2 {
            if self.buf.split_off_first()? != &TAG_MAP_KEY {
                return None;
            }
            match (self.text()?, *self.buf.split_off_first()?) {
                ("file", TAG_STR) => file = Some(self.text()?),
                ("line", TAG_U64) => line = Some(self.varint()?),
                ("line", TAG_I64) => line = Some(u64::try_from(self.signed()?).ok()?),
                _ => return None,
            }
        }
        if *self.buf.split_off_first()? != TAG_MAP_END {
            return None;
        }
        Some((file?, line?))
    }

    fn signed(&mut self) -> Option<i64> {
        let raw = self.varint()?;
        Some(((raw >> 1) as i64) ^ (-((raw & 1) as i64)))
    }

    pub fn next(&mut self) -> Option<Item<'a>> {
        Some(match *self.buf.split_off_first()? {
            TAG_NULL => Item::Null,
            TAG_FALSE => Item::Bool(false),
            TAG_TRUE => Item::Bool(true),
            TAG_I64 => Item::Int(self.signed()?),
            TAG_U64 => Item::Uint(self.varint()?),
            TAG_F64 => Item::Float(f64::from_le_bytes(
                self.buf.split_off(..8)?.try_into().ok()?,
            )),
            TAG_STR => Item::Str(self.text()?),
            TAG_SEQ_START => Item::Array,
            TAG_SEQ_END => Item::ArrayEnd,
            TAG_MAP_START => Item::Object,
            TAG_MAP_END => Item::ObjectEnd,
            TAG_MAP_KEY => Item::Key(self.text()?),
            TAG_CALLSITE => {
                let (file, line) = self.callsite()?;
                Item::Callsite(file, line)
            }
            _ => return None,
        })
    }
}
