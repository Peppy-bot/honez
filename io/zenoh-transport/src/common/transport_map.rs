//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! The map of the transports of a manager.
//!
//! The manager keeps a [`TransportMap`] under an async lock, which a task of the
//! manager can hold across its awaits: a unicast handshake holds it so that it makes
//! at most one transport for each peer. A reader that runs on a thread of a zenoh
//! runtime (a callback, or a sync function of the API) must not wait for that lock:
//! when the threads of the runtime wait for it, the task that holds it cannot
//! continue. So the entries of the map are under a sync lock that no one holds
//! across an await, and a [`TransportMapReader`] reads them without the async lock.

use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, RwLock},
};

use zenoh_core::{zread, zwrite};

pub(crate) struct TransportMap<K, V> {
    entries: Arc<RwLock<HashMap<K, V>>>,
}

/// Reads the entries of a [`TransportMap`] without its async lock. It does not see
/// a transport that a handshake in progress is making.
#[derive(Clone)]
pub(crate) struct TransportMapReader<K, V> {
    entries: Arc<RwLock<HashMap<K, V>>>,
}

impl<K: Eq + Hash, V: Clone> TransportMap<K, V> {
    pub(crate) fn new() -> Self {
        Self {
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub(crate) fn reader(&self) -> TransportMapReader<K, V> {
        TransportMapReader {
            entries: self.entries.clone(),
        }
    }

    pub(crate) fn get(&self, key: &K) -> Option<V> {
        zread!(self.entries).get(key).cloned()
    }

    pub(crate) fn len(&self) -> usize {
        zread!(self.entries).len()
    }

    pub(crate) fn values(&self) -> Vec<V> {
        zread!(self.entries).values().cloned().collect()
    }

    pub(crate) fn any_key(&self, predicate: impl Fn(&K) -> bool) -> bool {
        zread!(self.entries).keys().any(predicate)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        zwrite!(self.entries).insert(key, value)
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        zwrite!(self.entries).remove(key)
    }

    /// Takes all the entries out of the map.
    pub(crate) fn take(&mut self) -> HashMap<K, V> {
        std::mem::take(&mut *zwrite!(self.entries))
    }
}

impl<K: Eq + Hash, V: Clone> TransportMapReader<K, V> {
    pub(crate) fn values(&self) -> Vec<V> {
        zread!(self.entries).values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::Mutex as AsyncMutex;

    use super::TransportMap;

    #[test]
    fn a_reader_reads_the_entries_while_the_async_lock_of_the_map_is_held() {
        let map = Arc::new(AsyncMutex::new(TransportMap::new()));
        let reader = map.try_lock().unwrap().reader();

        let mut held = map.try_lock().unwrap();
        held.insert(1, "first");
        held.insert(2, "second");
        let mut values = reader.values();
        values.sort();
        assert_eq!(values, vec!["first", "second"]);

        assert_eq!(held.remove(&1), Some("first"));
        assert_eq!(reader.values(), vec!["second"]);

        assert_eq!(
            held.take().into_values().collect::<Vec<_>>(),
            vec!["second"]
        );
        assert!(reader.values().is_empty());
    }
}
