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

use std::borrow::Cow;
use std::fmt;

use baggage::Baggage;
use scopes::Key;
use scopes::Scope;
use scopes::ScopeGuard;
use serde::Deserialize;
use serde::Serialize;

pub static CONTEXT: Key<Context> = Key::new();

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
#[must_use = "Bind the returned context to a scope."]
pub struct Context(Baggage);

impl Context {
    pub const fn new() -> Self {
        Self(Baggage::new())
    }

    pub fn current() -> Self {
        Scope::current().get(&CONTEXT).cloned().unwrap_or_default()
    }

    pub fn enter(&self) -> ScopeGuard {
        CONTEXT.enter(self.clone())
    }

    pub fn with(self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        if key.as_ref().is_empty() {
            return self;
        }
        Self(self.0.with(key, value))
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.0.iter()
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl PartialEq for Context {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl Eq for Context {}

impl From<Baggage> for Context {
    fn from(value: Baggage) -> Self {
        Self(value)
    }
}

impl From<Context> for Baggage {
    fn from(value: Context) -> Self {
        value.0
    }
}

impl<K, V> FromIterator<(K, V)> for Context
where
    K: Into<Cow<'static, str>>,
    V: Into<Cow<'static, str>>,
{
    fn from_iter<I: IntoIterator<Item = (K, V)>>(pairs: I) -> Self {
        Self(pairs.into_iter().collect())
    }
}

impl<'a> IntoIterator for &'a Context {
    type Item = (&'a str, &'a str);
    type IntoIter = baggage::Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
