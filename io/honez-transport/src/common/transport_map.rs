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
//! A task of the manager that changes the map holds an async lock, and can hold it
//! across its awaits: a unicast handshake holds it so that it makes at most one
//! transport for each peer. A reader that runs on a thread of a zenoh runtime (a
//! callback, or a sync function of the API) must not wait for that lock: when the
//! threads of the runtime wait for it, the task that holds it cannot continue. So
//! the entries of the map are under a sync lock that no one holds across an await,
//! and [`TransportMap::values_without_wait`] reads them without the async lock.

use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, RwLock},
};

use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};
use honez_core::{zread, zwrite};

pub(crate) struct TransportMap<K, V> {
    changes: Arc<AsyncMutex<()>>,
    entries: RwLock<HashMap<K, V>>,
}

/// The right to change a [`TransportMap`], until it drops.
pub(crate) struct TransportMapGuard<'a, K, V> {
    _changes: AsyncMutexGuard<'a, ()>,
    entries: &'a RwLock<HashMap<K, V>>,
}

impl<K: Eq + Hash, V: Clone> TransportMap<K, V> {
    pub(crate) fn new() -> Self {
        Self {
            changes: Arc::new(AsyncMutex::new(())),
            entries: RwLock::new(HashMap::new()),
        }
    }

    /// Waits until no other task changes the map.
    pub(crate) async fn lock(&self) -> TransportMapGuard<'_, K, V> {
        TransportMapGuard {
            _changes: self.changes.lock().await,
            entries: &self.entries,
        }
    }

    /// Holds the right to change the map until the returned guard drops.
    #[cfg(feature = "test")]
    pub(crate) async fn lock_owned(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.changes.clone().lock_owned().await
    }

    /// The entries of the map, read without a wait for a task that changes it.
    pub(crate) fn values_without_wait(&self) -> Vec<V> {
        zread!(self.entries).values().cloned().collect()
    }
}

impl<K: Eq + Hash, V: Clone> TransportMapGuard<'_, K, V> {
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

#[cfg(test)]
mod tests {
    use super::TransportMap;

    #[tokio::test]
    async fn a_read_without_wait_returns_while_a_task_changes_the_map() {
        let map = TransportMap::new();

        let mut held = map.lock().await;
        held.insert(1, "first");
        held.insert(2, "second");
        let mut values = map.values_without_wait();
        values.sort();
        assert_eq!(values, vec!["first", "second"]);

        assert_eq!(held.remove(&1), Some("first"));
        assert_eq!(map.values_without_wait(), vec!["second"]);

        assert_eq!(
            held.take().into_values().collect::<Vec<_>>(),
            vec!["second"]
        );
        assert!(map.values_without_wait().is_empty());
    }
}
