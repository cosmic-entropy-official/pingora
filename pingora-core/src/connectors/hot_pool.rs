// Copyright 2026 Cloudflare, Inc.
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

//! Connections that were released a moment ago
//!
//! A connection in the [`pingora_pool::ConnectionPool`] has a task that watches it for a close, a
//! timeout or an eviction. On a busy proxy most connections are picked up again within
//! milliseconds, so that task, its channels and the LRU entry are made and thrown away for every
//! request. Here a released connection first waits without any of that. A sweep moves the ones
//! nobody picked up to the pool, where they are watched as before.
//!
//! The caller tests a connection before it uses it, so one that was closed while it waited here
//! is not reused.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How often each shard is swept. A connection waits here for one to two periods.
pub(super) const SWEEP_PERIOD: Duration = Duration::from_millis(250);
/// The longest a connection can wait here, with room for a sweep that runs late.
pub(super) const MAX_WAIT: Duration = Duration::from_secs(1);

/// Each thread uses its own shard, so threads do not wait for each other.
const SHARDS: usize = 64;
/// Connections per shard. Above it they go straight to the pool.
const MAX_PER_SHARD: usize = 256;

struct Waiting<T> {
    /// The value of [`Slots::sweeps`] when it was released.
    since: u64,
    item: T,
}

struct Slots<T> {
    groups: HashMap<u64, Vec<Waiting<T>>>,
    len: usize,
    sweeps: u64,
    /// Whether a task sweeps this shard.
    swept: bool,
}

#[repr(align(128))]
struct Shard<T>(Mutex<Slots<T>>);

/// See the module documentation.
pub(super) struct HotPool<T> {
    shards: Box<[Shard<T>]>,
    max_per_shard: usize,
}

fn own_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static OWN: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
    }
    OWN.with(|o| *o)
}

/// What the caller of [`HotPool::put`] has to do.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Put<T> {
    /// The connection is waiting here.
    Kept,
    /// The connection is waiting here, and the shard needs a sweeping task.
    NeedsSweep(usize),
    /// There is no room.
    Full(T),
}

impl<T> HotPool<T> {
    /// `pool_size` is the limit of the pool behind this one.
    pub fn new(pool_size: usize) -> Self {
        let shards = (0..SHARDS)
            .map(|_| {
                Shard(Mutex::new(Slots {
                    groups: HashMap::new(),
                    len: 0,
                    sweeps: 0,
                    swept: false,
                }))
            })
            .collect();
        HotPool {
            shards,
            max_per_shard: MAX_PER_SHARD.min(pool_size),
        }
    }

    pub fn put(&self, key: u64, item: T) -> Put<T> {
        let shard = own_shard();
        let mut slots = self.shards[shard].0.lock();
        if slots.len >= self.max_per_shard {
            return Put::Full(item);
        }
        slots.len += 1;
        let since = slots.sweeps;
        slots
            .groups
            .entry(key)
            .or_default()
            .push(Waiting { since, item });
        if std::mem::replace(&mut slots.swept, true) {
            Put::Kept
        } else {
            Put::NeedsSweep(shard)
        }
    }

    /// Take the connection that this thread released last.
    pub fn get(&self, key: u64) -> Option<T> {
        self.take(own_shard(), key)
    }

    /// Take a connection that another thread released.
    pub fn steal(&self, key: u64) -> Option<T> {
        let own = own_shard();
        (1..SHARDS).find_map(|i| self.take((own + i) % SHARDS, key))
    }

    fn take(&self, shard: usize, key: u64) -> Option<T> {
        let mut slots = self.shards[shard].0.lock();
        if slots.len == 0 {
            return None;
        }
        let waiting = slots.groups.get_mut(&key)?.pop()?;
        slots.len -= 1;
        Some(waiting.item)
    }

    /// Take the connections that have waited since the sweep before this one. `None` means that
    /// the shard is empty and its sweeping task has to end.
    pub fn sweep(&self, shard: usize) -> Option<Vec<(u64, T)>> {
        let mut slots = self.shards[shard].0.lock();
        if slots.len == 0 {
            slots.groups = HashMap::new();
            slots.swept = false;
            return None;
        }
        let now = slots.sweeps;
        slots.sweeps += 1;
        let mut old = Vec::new();
        slots.groups.retain(|key, group| {
            // The oldest are in front: connections are added and taken at the end.
            let n = group.partition_point(|w| w.since < now);
            old.extend(group.drain(..n).map(|w| (*key, w.item)));
            !group.is_empty()
        });
        slots.len -= old.len();
        Some(old)
    }

    /// Say that the task that sweeps `shard` is gone, so the next release starts a new one.
    fn abandon(&self, shard: usize) {
        self.shards[shard].0.lock().swept = false;
    }
}

/// Held by a sweeping task. If its runtime goes away before the shard is empty, another task can
/// take over.
pub(super) struct Sweeping<T> {
    pool: Arc<HotPool<T>>,
    shard: usize,
    done: bool,
}

impl<T> Sweeping<T> {
    pub fn new(pool: Arc<HotPool<T>>, shard: usize) -> Self {
        Sweeping {
            pool,
            shard,
            done: false,
        }
    }

    /// See [`HotPool::sweep`].
    pub fn sweep(&mut self) -> Option<Vec<(u64, T)>> {
        let old = self.pool.sweep(self.shard);
        self.done = old.is_none();
        old
    }
}

impl<T> Drop for Sweeping<T> {
    fn drop(&mut self) {
        if !self.done {
            self.pool.abandon(self.shard);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_the_last_one_released_for_the_key() {
        let p = HotPool::new(8);
        assert!(matches!(p.put(1, "a"), Put::NeedsSweep(_)));
        assert_eq!(p.put(1, "b"), Put::Kept);
        assert_eq!(p.put(2, "c"), Put::Kept);
        assert_eq!(p.get(1), Some("b"));
        assert_eq!(p.get(1), Some("a"));
        assert_eq!(p.get(1), None);
        assert_eq!(p.get(2), Some("c"));
    }

    #[test]
    fn sweeps_what_nobody_took() {
        let p = HotPool::new(8);
        let Put::NeedsSweep(shard) = p.put(1, "a") else {
            panic!("the first release starts a sweep")
        };
        assert_eq!(p.sweep(shard), Some(vec![]));
        p.put(1, "b");
        assert_eq!(p.sweep(shard), Some(vec![(1, "a")]));
        assert_eq!(p.sweep(shard), Some(vec![(1, "b")]));
        assert_eq!(p.sweep(shard), None);
        // the task ended, so the next release needs a new one
        assert_eq!(p.put(1, "c"), Put::NeedsSweep(shard));
    }

    #[test]
    fn a_lost_sweep_is_replaced() {
        let p = Arc::new(HotPool::new(8));
        let Put::NeedsSweep(shard) = p.put(1, "a") else {
            panic!("the first release starts a sweep")
        };
        drop(Sweeping::new(p.clone(), shard));
        assert_eq!(p.put(1, "b"), Put::NeedsSweep(shard));
    }

    #[test]
    fn is_limited_and_shared() {
        let p = Arc::new(HotPool::new(1));
        assert!(matches!(p.put(1, "a"), Put::NeedsSweep(_)));
        assert_eq!(p.put(1, "b"), Put::Full("b"));
        let q = p.clone();
        let other = std::thread::spawn(move || (q.get(1), q.steal(1)));
        assert_eq!(other.join().unwrap(), (None, Some("a")));
        assert_eq!(HotPool::new(0).put(1, "a"), Put::Full("a"));
    }
}
