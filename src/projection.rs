//! Authority side of sparse projections. Register a projection in the host's
//! typed dispatcher. Use a separate cache per source, access context and
//! projection. Only keys and leases travel across the boundary.
use std::collections::{BTreeMap, btree_map::Entry};

/// Allocate a fresh, non-repeating lease when a key enters demand. A key in
/// the overlap keeps its existing lease across scrolls.
#[derive(Default)]
pub struct Selected<K, L>(BTreeMap<K, L>);
impl<K: Ord + Clone, L> Selected<K, L> {
    pub fn replace(&mut self, keys: impl IntoIterator<Item = K>, mut mint: impl FnMut() -> L) {
        let mut next = BTreeMap::new();
        for k in keys {
            if let Entry::Vacant(e) = next.entry(k) {
                let lease = self.0.remove(e.key()).unwrap_or_else(&mut mint);
                e.insert(lease);
            }
        }
        self.0 = next;
    }
    pub fn current(&self, key: &K, lease: &L) -> bool
    where
        L: Eq,
    {
        self.0.get(key) == Some(lease)
    }
}

/// A worker can keep this snapshot while the subscription table changes.
/// Recheck each lease against the owner immediately before delivery.
#[derive(Clone, Eq, PartialEq)]
pub struct Audience<K, C, L>(BTreeMap<K, BTreeMap<C, L>>);
impl<K: Ord + Clone, C: Ord + Clone, L: Clone> Audience<K, C, L> {
    pub fn collect<'a>(subscriptions: impl IntoIterator<Item = (C, &'a Selected<K, L>)>) -> Self
    where
        K: 'a,
        L: 'a,
    {
        let mut grouped = BTreeMap::<K, BTreeMap<C, L>>::new();
        for (consumer, subscription) in subscriptions {
            for (k, lease) in &subscription.0 {
                grouped
                    .entry(k.clone())
                    .or_default()
                    .insert(consumer.clone(), lease.clone());
            }
        }
        Self(grouped)
    }
}
struct Cached<C, L, T> {
    value: T,
    sent: BTreeMap<C, L>,
}
/// Demand bounds the number of cached values. A content change evicts old
/// outputs even if all subscriber leases survived. A new subscriber only
/// pays the delivery cost for an already computed value.
pub struct ProjectionCache<V, K, C, L, T> {
    version: Option<V>,
    entries: BTreeMap<K, Cached<C, L, T>>,
}
impl<V, K, C, L, T> Default for ProjectionCache<V, K, C, L, T> {
    fn default() -> Self {
        Self {
            version: None,
            entries: BTreeMap::new(),
        }
    }
}
impl<V: Eq, K: Ord + Clone, C: Ord + Clone, L: Eq + Clone, T> ProjectionCache<V, K, C, L, T> {
    /// Stop on cancellation. Returning false from deliver leaves that lease
    /// unsatisfied. The next call retries without redoing projection work.
    pub fn refresh(
        &mut self,
        version: V,
        audience: &Audience<K, C, L>,
        mut cancelled: impl FnMut() -> bool,
        mut project: impl FnMut(&K) -> Option<T>,
        mut deliver: impl FnMut(&K, &C, &L, &T) -> bool,
    ) {
        if self.version.as_ref() != Some(&version) {
            self.version = Some(version);
            self.entries.clear();
        }
        self.entries.retain(|k, _| audience.0.contains_key(k));
        for (k, wanted) in &audience.0 {
            if cancelled() {
                break;
            }
            let cached = match self.entries.entry(k.clone()) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => {
                    let Some(value) = project(k) else { continue };
                    e.insert(Cached {
                        value,
                        sent: BTreeMap::new(),
                    })
                }
            };
            if &cached.sent == wanted {
                continue;
            }
            cached
                .sent
                .retain(|consumer, lease| wanted.get(consumer) == Some(lease));
            for (consumer, lease) in wanted {
                if !cached.sent.contains_key(consumer) && deliver(k, consumer, lease, &cached.value)
                {
                    cached.sent.insert(consumer.clone(), lease.clone());
                }
            }
        }
    }
}
