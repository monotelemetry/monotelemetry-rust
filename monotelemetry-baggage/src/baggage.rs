use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use crate::wire;

const INLINE_CAP: usize = 3 * size_of::<usize>() - 2;

const STACK_FMT_CAP: usize = 256;

#[derive(Clone)]
enum SharedStr {
    Static(&'static str),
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
            Self::Static(s) => s.as_bytes(),
            Self::Shared(s) => s.as_bytes(),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, buf } => std::str::from_utf8(&buf[..usize::from(*len)])
                .expect("inline SharedStr contains valid UTF-8"),
            Self::Static(s) => s,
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

type Entry = (SharedStr, SharedStr);
type BaggageEntries = Arc<[Entry]>;

const MAX_CHANGES: usize = 2;
type Changes = [Option<Change>; MAX_CHANGES];

#[derive(Clone)]
struct Change {
    index: usize,
    entry: Entry,
}

struct Delta {
    base: BaggageEntries,
    changes: Changes,
    len: usize,
}

struct Slot {
    key: &'static str,
    index: usize,
    value: usize,
}

struct Layout {
    base: Baggage,
    slots: Vec<Slot>,
    len: usize,
}

pub struct StaticFields<const N: usize>(Arc<Layout>);

impl<const N: usize> StaticFields<N> {
    pub fn new(mut base: Baggage, keys: [&'static str; N]) -> Self {
        if !matches!(base.0, Storage::Empty | Storage::Flat(_)) {
            base = Baggage::flat((0..base.len()).map(|i| base.owned_at(i)));
        }
        let mut len = base.len();
        let mut slots: Vec<Slot> = Vec::with_capacity(N.min(Baggage::MAX_ENTRIES));
        for (value, key) in keys.into_iter().enumerate() {
            if key.is_empty() {
                continue;
            }
            if let Some(slot) = slots.iter_mut().find(|s| s.key == key) {
                slot.value = value;
                continue;
            }
            let index = base
                .entries_slice()
                .iter()
                .position(|(k, _)| k.as_bytes() == key.as_bytes())
                .unwrap_or(len);
            if index < Baggage::MAX_ENTRIES {
                slots.push(Slot { key, index, value });
                len = len.max(index + 1);
            }
        }
        Self(Arc::new(Layout { base, slots, len }))
    }

    pub fn base(&self) -> &Baggage {
        &self.0.base
    }

    #[inline]
    pub fn bind(&self, values: &'static [&'static str; N]) -> Baggage {
        Baggage(Storage::Static(self.0.clone(), values))
    }
}

#[derive(Clone, Default)]
enum Storage {
    #[default]
    Empty,
    Flat(BaggageEntries),
    Static(Arc<Layout>, &'static [&'static str]),
    Dynamic(Arc<Delta>),
}

#[derive(Clone, Default)]
#[must_use = "Baggage is immutable. Use the returned value to keep the changes."]
pub struct Baggage(Storage);

impl PartialEq for Baggage {
    fn eq(&self, other: &Self) -> bool {
        if self.shares_storage(other) {
            return true;
        }
        self.len() == other.len()
            && self
                .iter()
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl Eq for Baggage {}

impl fmt::Debug for Baggage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl Baggage {
    pub const BAGGAGE_HEADER: &'static str = wire::BAGGAGE_HEADER;

    pub const MAX_ENTRIES: usize = wire::MAX_BAGGAGE_ENTRIES;

    pub const MAX_BYTES: usize = wire::MAX_BAGGAGE_BYTES;

    pub const fn new() -> Self {
        Self(Storage::Empty)
    }

    fn flat(entries: impl ExactSizeIterator<Item = Entry>) -> Self {
        if entries.len() == 0 {
            return Self::new();
        }
        Self(Storage::Flat(entries.collect()))
    }

    pub(crate) fn from_unique_pairs<'a>(pairs: Vec<(&'a str, Cow<'a, str>)>) -> Self {
        Self::flat(
            pairs
                .into_iter()
                .map(|(key, value)| (SharedStr::from_str(key), SharedStr::from_str(&value))),
        )
    }

    fn shares_storage(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Storage::Empty, Storage::Empty) => true,
            (Storage::Flat(a), Storage::Flat(b)) => Arc::ptr_eq(a, b),
            (Storage::Dynamic(a), Storage::Dynamic(b)) => Arc::ptr_eq(a, b),
            (Storage::Static(a, left), Storage::Static(b, right)) => {
                Arc::ptr_eq(a, b) && left == right
            }
            _ => false,
        }
    }

    fn entries_slice(&self) -> &[Entry] {
        match &self.0 {
            Storage::Empty => &[],
            Storage::Flat(entries) => entries,
            Storage::Static(layout, _) => layout.base.entries_slice(),
            Storage::Dynamic(delta) => &delta.base,
        }
    }

    fn owned_at(&self, index: usize) -> Entry {
        match &self.0 {
            Storage::Static(layout, values) => {
                if let Some(slot) = layout.slots.iter().find(|s| s.index == index) {
                    return (
                        SharedStr::Static(slot.key),
                        SharedStr::Static(values[slot.value]),
                    );
                }
            }
            Storage::Dynamic(delta) => {
                if let Some(change) = delta.changes.iter().flatten().find(|c| c.index == index) {
                    return change.entry.clone();
                }
            }
            _ => {}
        }
        self.entries_slice()[index].clone()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        match &self.0 {
            Storage::Empty => 0,
            Storage::Flat(entries) => entries.len(),
            Storage::Static(layout, _) => layout.len,
            Storage::Dynamic(delta) => delta.len,
        }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        match &self.0 {
            Storage::Static(layout, values) => {
                if let Some(slot) = layout.slots.iter().find(|s| s.key == key) {
                    return Some(values[slot.value]);
                }
            }
            Storage::Dynamic(delta) => {
                for change in delta.changes.iter().flatten() {
                    if change.entry.0.as_bytes() == key.as_bytes() {
                        return Some(change.entry.1.as_str());
                    }
                }
            }
            _ => {}
        }
        self.entries_slice()
            .iter()
            .find(|(k, _)| k.as_bytes() == key.as_bytes())
            .map(|(_, v)| v.as_str())
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        let base = self.entries_slice();
        (0..self.len()).map(move |i| {
            match &self.0 {
                Storage::Static(layout, values) => {
                    if let Some(slot) = layout.slots.iter().find(|s| s.index == i) {
                        return (slot.key, values[slot.value]);
                    }
                }
                Storage::Dynamic(delta) => {
                    if let Some(change) = delta.changes.iter().flatten().find(|c| c.index == i) {
                        return (change.entry.0.as_str(), change.entry.1.as_str());
                    }
                }
                _ => {}
            }
            let (key, value) = &base[i];
            (key.as_str(), value.as_str())
        })
    }

    #[inline]
    pub fn with(&self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        let key = key.as_ref();
        if key.is_empty() {
            return self.clone();
        }
        let entries = match &self.0 {
            Storage::Empty => &[][..],
            Storage::Flat(entries) if entries.len() <= MAX_CHANGES => entries.as_ref(),
            _ => return self.with_many([(key, value)]),
        };
        let value = SharedStr::from_display(&value);
        let updated = match entries
            .iter()
            .position(|(k, _)| k.as_bytes() == key.as_bytes())
        {
            Some(index) => entries[..index]
                .iter()
                .cloned()
                .chain(std::iter::once((entries[index].0.clone(), value)))
                .chain(entries[index + 1..].iter().cloned())
                .collect(),
            None => entries
                .iter()
                .cloned()
                .chain(std::iter::once((SharedStr::from_str(key), value)))
                .collect(),
        };
        Self(Storage::Flat(updated))
    }

    pub fn with_many<K, V, I>(&self, kvs: I) -> Self
    where
        K: AsRef<str>,
        V: fmt::Display,
        I: IntoIterator<Item = (K, V)>,
    {
        self.update(kvs.into_iter(), |key, value| {
            (SharedStr::from_str(key), SharedStr::from_display(&value))
        })
    }

    fn updated_entries(
        &self,
        len: usize,
        mut changes: Changes,
    ) -> impl ExactSizeIterator<Item = Entry> {
        (0..len).map(move |index| {
            for slot in &mut changes {
                if slot.as_ref().is_some_and(|c| c.index == index) {
                    return slot.take().unwrap().entry;
                }
            }
            self.owned_at(index)
        })
    }

    fn update<K: AsRef<str>, V>(
        &self,
        mut items: impl Iterator<Item = (K, V)>,
        capture: impl Fn(&str, V) -> Entry,
    ) -> Self {
        let base = self.entries_slice();
        let mut changes = match &self.0 {
            Storage::Dynamic(delta) => delta.changes.clone(),
            _ => [const { None }; MAX_CHANGES],
        };
        let mut len = self.len();
        let mut changed = false;
        let mut remaining = None;
        for (key, value) in items.by_ref() {
            let name = key.as_ref();
            if name.is_empty() {
                continue;
            }
            if matches!(self.0, Storage::Static(..)) {
                remaining = Some((key, value));
                break;
            }
            if let Some(change) = changes
                .iter_mut()
                .flatten()
                .find(|c| c.entry.0.as_bytes() == name.as_bytes())
            {
                change.entry = capture(name, value);
                changed = true;
                continue;
            }
            let index = base
                .iter()
                .position(|(k, _)| k.as_bytes() == name.as_bytes())
                .unwrap_or(len);
            if index == Self::MAX_ENTRIES {
                continue;
            }
            let Some(slot) = changes.iter_mut().find(|c| c.is_none()) else {
                remaining = Some((key, value));
                break;
            };
            *slot = Some(Change {
                index,
                entry: capture(name, value),
            });
            len = len.max(index + 1);
            changed = true;
        }

        if let Some(next) = remaining {
            let mut entries = Vec::with_capacity(
                (len + 1)
                    .saturating_add(items.size_hint().0)
                    .min(Self::MAX_ENTRIES),
            );
            entries.extend(self.updated_entries(len, changes));
            for (key, value) in std::iter::once(next).chain(items) {
                let name = key.as_ref();
                if name.is_empty() {
                    continue;
                }
                if let Some(current) = entries
                    .iter_mut()
                    .find(|(k, _)| k.as_bytes() == name.as_bytes())
                {
                    *current = capture(name, value);
                } else if entries.len() < Self::MAX_ENTRIES {
                    entries.push(capture(name, value));
                }
            }
            return Self::flat(entries.into_iter());
        }
        if !changed {
            return self.clone();
        }
        let base = match &self.0 {
            Storage::Flat(entries) if entries.len() > MAX_CHANGES => entries,
            Storage::Dynamic(delta) => &delta.base,
            _ => return Self::flat(self.updated_entries(len, changes)),
        };
        Self(Storage::Dynamic(Arc::new(Delta {
            base: base.clone(),
            changes,
            len,
        })))
    }

    pub fn merge_from(&self, overlay: &Self) -> Self {
        if overlay.is_empty() || self.shares_storage(overlay) {
            return self.clone();
        }
        if self.is_empty() {
            return overlay.clone();
        }
        self.update(
            overlay.iter().enumerate().map(|(i, (key, _))| (key, i)),
            |_, i| overlay.owned_at(i),
        )
    }

    pub fn without(&self, key: &str) -> Self {
        let Some(pos) = self.iter().position(|(k, _)| k == key) else {
            return self.clone();
        };
        Self::flat((0..self.len() - 1).map(|i| self.owned_at(if i < pos { i } else { i + 1 })))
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

        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (key, value) in self.iter() {
            map.serialize_entry(key, value)?;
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
                Ok(Baggage::flat(entries.into_iter()))
            }
        }

        deserializer.deserialize_map(BaggageVisitor)
    }
}
