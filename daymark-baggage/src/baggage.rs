use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use crate::wire;

const INLINE_CAP: usize = 3 * size_of::<usize>() - 2;

const STACK_FMT_CAP: usize = 256;

type BaggageEntries = Arc<[(SharedStr, SharedStr)]>;

#[derive(Clone)]
enum SharedStr {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Shared(Arc<str>),
}

impl SharedStr {
    fn from_str(s: &str) -> Self {
        if s.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            Self::Inline {
                len: u8::try_from(s.len()).expect("inline SharedStr length fits in u8"),
                buf,
            }
        } else {
            Self::Shared(Arc::from(s))
        }
    }

    fn from_display(value: &impl fmt::Display) -> Self {
        let mut buf = StackFmt::new();
        fmt::write(&mut buf, format_args!("{value}"))
            .expect("a Display implementation returned an error unexpectedly");
        buf.into_shared_str()
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => &buf[..usize::from(*len)],
            Self::Shared(s) => s.as_bytes(),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, buf } => std::str::from_utf8(&buf[..usize::from(*len)])
                .expect("inline SharedStr contains valid UTF-8"),
            Self::Shared(s) => s,
        }
    }
}

impl PartialEq for SharedStr {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for SharedStr {}

enum FmtOverflow {
    Single(Arc<str>),
    Spilled(String),
}

struct StackFmt {
    buf: [u8; STACK_FMT_CAP],
    len: usize,
    overflow: Option<FmtOverflow>,
}

impl StackFmt {
    fn new() -> Self {
        Self {
            buf: [0u8; STACK_FMT_CAP],
            len: 0,
            overflow: None,
        }
    }

    fn into_shared_str(self) -> SharedStr {
        if let Some(overflow) = self.overflow {
            return match overflow {
                FmtOverflow::Single(s) => SharedStr::Shared(s),
                FmtOverflow::Spilled(s) => SharedStr::Shared(Arc::from(s)),
            };
        }
        let bytes = &self.buf[..self.len];
        if bytes.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            SharedStr::Inline {
                len: u8::try_from(bytes.len()).expect("inline SharedStr length fits in u8"),
                buf,
            }
        } else {
            let text =
                std::str::from_utf8(bytes).expect("StackFmt only appends valid UTF-8 slices");
            SharedStr::Shared(Arc::from(text))
        }
    }
}

impl fmt::Write for StackFmt {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if s.is_empty() {
            return Ok(());
        }
        if let Some(overflow) = &mut self.overflow {
            match overflow {
                FmtOverflow::Single(first) => {
                    let mut owned = String::with_capacity(first.len().saturating_add(s.len()));
                    owned.push_str(first);
                    owned.push_str(s);
                    *overflow = FmtOverflow::Spilled(owned);
                }
                FmtOverflow::Spilled(owned) => {
                    owned.push_str(s);
                }
            }
            return Ok(());
        }
        if let Some(end) = self.len.checked_add(s.len())
            && end <= STACK_FMT_CAP
        {
            self.buf[self.len..end].copy_from_slice(s.as_bytes());
            self.len = end;
            return Ok(());
        }
        if self.len == 0 {
            self.overflow = Some(FmtOverflow::Single(Arc::from(s)));
            return Ok(());
        }
        let prefix = std::str::from_utf8(&self.buf[..self.len])
            .expect("StackFmt only appends valid UTF-8 slices");
        let mut owned = String::with_capacity(self.len.saturating_add(s.len()));
        owned.push_str(prefix);
        owned.push_str(s);
        self.overflow = Some(FmtOverflow::Spilled(owned));
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct Baggage {
    entries: Option<BaggageEntries>,
}

impl PartialEq for Baggage {
    fn eq(&self, other: &Self) -> bool {
        if let (Some(a), Some(b)) = (&self.entries, &other.entries)
            && Arc::ptr_eq(a, b)
        {
            return true;
        }
        let a = self.entries_slice();
        let b = other.entries_slice();
        a.len() == b.len()
            && a.iter().all(|(k, v)| {
                b.iter()
                    .find(|(ok, _)| ok.as_bytes() == k.as_bytes())
                    .is_some_and(|(_, ov)| ov.as_bytes() == v.as_bytes())
            })
    }
}

impl Eq for Baggage {}

impl fmt::Debug for Baggage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (key, value) in self.entries_slice() {
            map.entry(&key.as_str(), &value.as_str());
        }
        map.finish()
    }
}

impl Baggage {
    pub const BAGGAGE_HEADER: &'static str = wire::BAGGAGE_HEADER;

    pub const MAX_ENTRIES: usize = wire::MAX_BAGGAGE_ENTRIES;

    pub const MAX_BYTES: usize = wire::MAX_BAGGAGE_BYTES;

    pub const fn new() -> Self {
        Self { entries: None }
    }

    pub(crate) fn from_unique_pairs<'a>(pairs: Vec<(&'a str, Cow<'a, str>)>) -> Self {
        if pairs.is_empty() {
            return Self::new();
        }
        let entries: BaggageEntries = pairs
            .into_iter()
            .map(|(key, value)| (SharedStr::from_str(key), SharedStr::from_str(&value)))
            .collect();
        Self {
            entries: Some(entries),
        }
    }

    fn entries_slice(&self) -> &[(SharedStr, SharedStr)] {
        self.entries.as_deref().unwrap_or(&[])
    }

    pub fn is_empty(&self) -> bool {
        self.entries_slice().is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries_slice().len()
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries_slice()
            .iter()
            .find(|(entry_key, _)| entry_key.as_bytes() == key.as_bytes())
            .map(|(_, value)| value.as_str())
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.entries_slice()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn with(&self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        let key = key.as_ref();
        if key.is_empty() {
            return self.clone();
        }
        let existing = self.entries_slice();
        if let Some(pos) = existing
            .iter()
            .position(|(k, _)| k.as_bytes() == key.as_bytes())
        {
            let value = SharedStr::from_display(&value);
            let stored_key = existing[pos].0.clone();
            let entries: BaggageEntries = existing[..pos]
                .iter()
                .cloned()
                .chain(std::iter::once((stored_key, value)))
                .chain(existing[pos + 1..].iter().cloned())
                .collect();
            Self {
                entries: Some(entries),
            }
        } else if existing.len() < wire::MAX_BAGGAGE_ENTRIES {
            let key = SharedStr::from_str(key);
            let value = SharedStr::from_display(&value);
            let entries: BaggageEntries = existing
                .iter()
                .cloned()
                .chain(std::iter::once((key, value)))
                .collect();
            Self {
                entries: Some(entries),
            }
        } else {
            self.clone()
        }
    }

    pub fn with_many<K, V, I>(&self, kvs: I) -> Self
    where
        K: AsRef<str>,
        V: fmt::Display,
        I: IntoIterator<Item = (K, V)>,
    {
        let iter = kvs.into_iter();
        let extra_hint = iter.size_hint().0;
        let existing_entries = self.entries_slice();
        let capacity = existing_entries
            .len()
            .saturating_add(extra_hint.max(1))
            .min(wire::MAX_BAGGAGE_ENTRIES);
        let init_entries = || {
            let mut vec = Vec::with_capacity(capacity);
            vec.extend(existing_entries.iter().cloned());
            vec
        };
        let mut entries: Option<Vec<(SharedStr, SharedStr)>> = None;
        for (key, value) in iter {
            let key = key.as_ref();
            if key.is_empty() {
                continue;
            }
            let current = entries.as_deref().unwrap_or(existing_entries);
            if let Some(pos) = current
                .iter()
                .position(|(k, _)| k.as_bytes() == key.as_bytes())
            {
                let value = SharedStr::from_display(&value);
                entries.get_or_insert_with(init_entries)[pos].1 = value;
            } else if current.len() < wire::MAX_BAGGAGE_ENTRIES {
                let key = SharedStr::from_str(key);
                let value = SharedStr::from_display(&value);
                entries.get_or_insert_with(init_entries).push((key, value));
            }
        }
        match entries {
            Some(entries) => Self {
                entries: Some(Arc::from(entries)),
            },
            None => self.clone(),
        }
    }

    pub fn merge_from(&self, overlay: &Self) -> Self {
        let overlay_entries = overlay.entries_slice();
        if overlay_entries.is_empty() {
            return self.clone();
        }
        let base_entries = self.entries_slice();
        if base_entries.is_empty() {
            return overlay.clone();
        }
        if let (Some(a), Some(b)) = (&self.entries, &overlay.entries)
            && Arc::ptr_eq(a, b)
        {
            return self.clone();
        }
        let mut entries = Vec::with_capacity(
            base_entries
                .len()
                .saturating_add(overlay_entries.len())
                .min(wire::MAX_BAGGAGE_ENTRIES),
        );
        entries.extend(base_entries.iter().cloned());
        for (key, value) in overlay_entries {
            if let Some(existing) = entries
                .iter_mut()
                .find(|(k, _)| k.as_bytes() == key.as_bytes())
            {
                existing.1 = value.clone();
            } else if entries.len() < wire::MAX_BAGGAGE_ENTRIES {
                entries.push((key.clone(), value.clone()));
            }
        }
        Self {
            entries: Some(Arc::from(entries)),
        }
    }

    pub fn without(&self, key: &str) -> Self {
        let existing = self.entries_slice();
        let Some(pos) = existing
            .iter()
            .position(|(k, _)| k.as_bytes() == key.as_bytes())
        else {
            return self.clone();
        };
        if existing.len() == 1 {
            return Self::new();
        }
        let entries: BaggageEntries = existing[..pos]
            .iter()
            .cloned()
            .chain(existing[pos + 1..].iter().cloned())
            .collect();
        Self {
            entries: Some(entries),
        }
    }

    pub fn encode_baggage(&self) -> Option<String> {
        wire::encode(self)
    }

    pub fn decode_baggage<'a>(headers: impl IntoIterator<Item = &'a str>) -> Self {
        wire::decode(headers)
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Baggage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;

        let entries = self.entries_slice();
        let mut map = serializer.serialize_map(Some(entries.len()))?;
        for (key, value) in entries {
            map.serialize_entry(key.as_str(), value.as_str())?;
        }
        map.end()
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for SharedStr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SharedStrVisitor;

        impl serde::de::Visitor<'_> for SharedStrVisitor {
            type Value = SharedStr;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(SharedStr::from_str(v))
            }
        }

        deserializer.deserialize_str(SharedStrVisitor)
    }
}

#[cfg(feature = "serde")]
struct ValidateStr;

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for ValidateStr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ValidateStrVisitor;

        impl serde::de::Visitor<'_> for ValidateStrVisitor {
            type Value = ValidateStr;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, _v: &str) -> Result<Self::Value, E> {
                Ok(ValidateStr)
            }
        }

        deserializer.deserialize_str(ValidateStrVisitor)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Baggage {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BaggageVisitor;

        impl<'de> serde::de::Visitor<'de> for BaggageVisitor {
            type Value = Baggage;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of string keys to string values")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries: Vec<(SharedStr, SharedStr)> =
                    Vec::with_capacity(map.size_hint().unwrap_or(0).min(wire::MAX_BAGGAGE_ENTRIES));
                while let Some(key) = map.next_key::<SharedStr>()? {
                    if key.as_bytes().is_empty() {
                        let _ = map.next_value::<ValidateStr>()?;
                        continue;
                    }
                    if let Some(existing) = entries
                        .iter_mut()
                        .find(|(k, _)| k.as_bytes() == key.as_bytes())
                    {
                        existing.1 = map.next_value::<SharedStr>()?;
                    } else if entries.len() < wire::MAX_BAGGAGE_ENTRIES {
                        let value = map.next_value::<SharedStr>()?;
                        entries.push((key, value));
                    } else {
                        let _ = map.next_value::<ValidateStr>()?;
                    }
                }
                Ok(Baggage {
                    entries: (!entries.is_empty()).then(|| Arc::from(entries)),
                })
            }
        }

        deserializer.deserialize_map(BaggageVisitor)
    }
}
