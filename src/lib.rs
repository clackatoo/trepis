#![doc = include_str!("../README.md")]
//! Typed replication state machines. Transport, domain validation and durable
//! storage are host responsibilities. No networking in a read or snapshot.
#![forbid(unsafe_code)]
use std::{
    collections::{BTreeMap, VecDeque},
    ops::{Deref, Range},
    sync::Arc,
    time::{Duration, Instant},
};
use trellis::{Graph, Live, Writer};

mod projection;
pub use projection::*;
mod publication;
pub use publication::*;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Connection {
    Current,
    Disconnected,
    Resync,
    Private,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamp<V> {
    pub version: V,
    pub generation: u64,
    pub connection: Connection,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    Stale,
    Gap,
    Invalid,
}
/// Own exactly one working root. Reactive dependents can track its stamp
/// without making every single-row update copy a viewport.
pub struct Mirror<T, V> {
    root: Arc<T>,
    stamp: Writer<Stamp<V>>,
    generation: u64,
}
impl<T, V> Deref for Mirror<T, V> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.root
    }
}
impl<T, V: Copy + Eq> Mirror<T, V> {
    pub fn new(graph: &Graph, name: impl Into<Arc<str>>, initial: T, version: V) -> Self {
        Self {
            root: Arc::new(initial),
            stamp: graph.value(
                name,
                Stamp {
                    version,
                    generation: 0,
                    connection: Connection::Current,
                },
            ),
            generation: 0,
        }
    }
    pub fn live(&self) -> Live<Stamp<V>> {
        self.stamp.live()
    }
    pub fn snapshot(&self) -> Arc<T> {
        self.root.clone()
    }
    pub fn ticket(&self) -> Ticket {
        Ticket(self.generation)
    }
    pub fn invalidate(&mut self, status: Connection) -> Ticket {
        self.generation += 1;
        let version = self.stamp.snapshot().version;
        self.stamp.set(Stamp {
            version,
            generation: self.generation,
            connection: status,
        });
        self.ticket()
    }
    pub fn replace(&mut self, ticket: Ticket, value: T, version: V) -> Result<(), Rejected> {
        if ticket != self.ticket() {
            return Err(Rejected::Stale);
        }
        self.root = Arc::new(value);
        // A projection or a producer's partial result can change while the
        // underlying document version stays fixed.
        self.stamp.publish(
            Stamp {
                version,
                generation: self.generation,
                connection: Connection::Current,
            },
            (),
        );
        Ok(())
    }
    /// The domain operation must validate before mutation and leave the root
    /// unchanged on false. A discontinuity requires a full replacement.
    pub fn apply(
        &mut self,
        ticket: Ticket,
        base: V,
        version: V,
        apply: impl FnOnce(&mut T) -> bool,
    ) -> Result<(), Rejected>
    where
        T: Clone,
    {
        if ticket != self.ticket() {
            return Err(Rejected::Stale);
        }
        let current = self.stamp.snapshot();
        if current.connection != Connection::Current || current.version != base {
            self.invalidate(Connection::Resync);
            return Err(Rejected::Gap);
        }
        if !apply(Arc::make_mut(&mut self.root)) {
            self.invalidate(Connection::Resync);
            return Err(Rejected::Invalid);
        }
        self.stamp.publish(
            Stamp {
                version,
                generation: self.generation,
                connection: Connection::Current,
            },
            (),
        );
        Ok(())
    }
}

pub trait Intent {
    type Id: Copy + Eq;
    fn id(&self) -> Self::Id;
    fn cost(&self) -> usize;
}
/// Ordered optimistic log. Only a contiguous prefix may be in flight.
/// A window bounds link occupancy separately from admission to the draft.
/// Admission does not advance the sequence if it refuses an operation.
pub struct Outbox<T> {
    pending: VecDeque<T>,
    bytes: usize,
    limit: usize,
    capacity: usize,
    confirmed: u64,
    flight: usize,
    flight_bytes: usize,
    // Leading operations whose outcome was unknown at the last disconnect.
    uncertain: usize,
}
impl<T> Deref for Outbox<T> {
    type Target = VecDeque<T>;
    fn deref(&self) -> &Self::Target {
        &self.pending
    }
}
impl<T: Intent> Outbox<T> {
    pub fn new(capacity: usize, limit: usize) -> Self {
        Self {
            pending: VecDeque::new(),
            bytes: 0,
            limit,
            capacity,
            confirmed: 0,
            flight: 0,
            flight_bytes: 0,
            uncertain: 0,
        }
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn confirmed(&self) -> u64 {
        self.confirmed
    }
    pub fn can_admit(&self, cost: usize) -> bool {
        self.pending.len() < self.capacity
            && cost <= self.limit - self.bytes
            && self
                .confirmed
                .checked_add(self.pending.len() as u64 + 1)
                .is_some()
    }
    pub fn admit(&mut self, item: T) -> Result<u64, T> {
        let cost = item.cost();
        if !self.can_admit(cost) {
            return Err(item);
        }
        self.pending.push_back(item);
        self.bytes += cost;
        Ok(self.confirmed + self.pending.len() as u64)
    }
    pub fn sent_count(&self) -> usize {
        self.flight
    }
    pub fn in_flight(&self) -> bool {
        self.flight != 0
    }
    /// Allow an oversized head alone so a large paste always makes progress.
    pub fn dispatchable(&self, count: usize, bytes: usize) -> Option<&T> {
        let next = self.pending.get(self.flight)?;
        (self.flight < count
            && (self.flight == 0 || self.flight_bytes.saturating_add(next.cost()) <= bytes))
            .then_some(next)
    }
    /// Call after transport admission, never on a full channel.
    pub fn sent(&mut self, id: T::Id) -> bool {
        let Some(item) = self.pending.get(self.flight) else {
            return false;
        };
        if item.id() != id {
            return false;
        }
        self.flight += 1;
        self.flight_bytes += item.cost();
        true
    }
    /// Whether an operation from before the last disconnect is unresolved.
    /// Operations admitted since then do not extend recovery.
    pub fn recovering(&self) -> bool {
        self.uncertain != 0
    }
    /// Everything pending now needs reconciling. This includes operations
    /// which were admitted but never sent, so the prefix never shrinks here.
    pub fn disconnect(&mut self) {
        self.flight = 0;
        self.flight_bytes = 0;
        self.uncertain = self.pending.len();
    }
    /// Only call after validating the authoritative observation or durable
    /// receipt. A duplicate, out-of-order or late receipt consumes nothing.
    pub fn reflect(&mut self, id: T::Id) -> bool {
        if self.pending.front().is_none_or(|op| op.id() != id) {
            return false;
        }
        let cost = self.pending.pop_front().unwrap().cost();
        self.bytes -= cost;
        if self.flight != 0 {
            self.flight -= 1;
            self.flight_bytes -= cost;
        }
        self.confirmed += 1;
        self.uncertain = self.uncertain.saturating_sub(1);
        true
    }
}

/// Host-supplied channel. Backpressure returns ownership to the producer.
pub trait Channel<M> {
    fn try_send(&mut self, message: M) -> Result<(), M>;
}
#[derive(Debug, PartialEq, Eq)]
pub enum Subscription<K> {
    Attach(K, Ticket),
    Detach(K, Ticket),
}
struct Interest {
    ticket: Ticket,
    count: usize,
    until: Option<Instant>,
}
/// The key includes the authority, access context, projection and parameters.
/// Never merge distinct access contexts on the basis of a resource ID alone.
pub struct Demand<K> {
    entries: BTreeMap<K, Interest>,
    sequence: u64,
    grace: Duration,
}
impl<K: Ord + Clone> Demand<K> {
    pub fn new(grace: Duration) -> Self {
        Self {
            entries: BTreeMap::new(),
            sequence: 0,
            grace,
        }
    }
    pub fn acquire(
        &mut self,
        key: K,
        channel: &mut impl Channel<Subscription<K>>,
    ) -> Option<Ticket> {
        if let Some(e) = self.entries.get_mut(&key) {
            e.count += 1;
            e.until = None;
            return Some(e.ticket);
        }
        self.sequence += 1;
        let ticket = Ticket(self.sequence);
        channel
            .try_send(Subscription::Attach(key.clone(), ticket))
            .ok()?;
        self.entries.insert(
            key,
            Interest {
                ticket,
                count: 1,
                until: None,
            },
        );
        Some(ticket)
    }
    pub fn current(&self, key: &K, ticket: Ticket) -> bool {
        self.entries.get(key).is_some_and(|e| e.ticket == ticket)
    }
    pub fn release(&mut self, key: &K, ticket: Ticket, now: Instant) {
        if let Some(e) = self.entries.get_mut(key)
            && e.ticket == ticket
            && e.count > 0
        {
            e.count -= 1;
            if e.count == 0 {
                e.until = Some(now + self.grace)
            }
        }
    }
    pub fn expire(&mut self, now: Instant, channel: &mut impl Channel<Subscription<K>>) {
        self.entries.retain(|k, e| {
            e.until.is_none_or(|t| t > now)
                || channel
                    .try_send(Subscription::Detach(k.clone(), e.ticket))
                    .is_err()
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Item<'a, T> {
    Loaded(&'a T),
    Unloaded,
    Absent,
    Evicted,
}
pub struct Projection<T> {
    extent: Range<u64>,
    visible: Range<u64>,
    items: BTreeMap<u64, T>,
    generation: u64,
}
impl<T> Default for Projection<T> {
    fn default() -> Self {
        Self {
            extent: 0..0,
            visible: 0..0,
            items: BTreeMap::new(),
            generation: 0,
        }
    }
}
impl<T> Projection<T> {
    pub fn select(&mut self, extent: Range<u64>, visible: Range<u64>) -> Ticket {
        self.generation += 1;
        self.extent = extent;
        self.items
            .retain(|i, _| self.extent.contains(i) && visible.contains(i));
        self.visible = visible;
        Ticket(self.generation)
    }
    pub fn fill(&mut self, ticket: Ticket, index: u64, item: T) -> Result<(), T> {
        if ticket.0 != self.generation
            || !self.extent.contains(&index)
            || !self.visible.contains(&index)
        {
            return Err(item);
        }
        self.items.insert(index, item);
        Ok(())
    }
    pub fn get(&self, index: u64) -> Item<'_, T> {
        if index < self.extent.start {
            return Item::Evicted;
        }
        if index >= self.extent.end {
            return Item::Absent;
        }
        self.items.get(&index).map_or(Item::Unloaded, Item::Loaded)
    }
}
/// Canonical, bounded union of overlapping view demands. The caller owns
/// the order of precedence through the supplied bounds and sort order.
pub fn pages(ranges: impl Iterator<Item = Range<u32>>, limit: usize) -> Vec<u32> {
    let mut pages = Vec::new();
    for range in ranges {
        pages.extend(range.take(limit));
        pages.sort_unstable();
        pages.dedup();
        pages.truncate(limit)
    }
    pages
}

/// Replace a whole sparse projection on one ordered resource stream. The
/// correlated acknowledgement acts as a barrier before events for new keys.
/// This allows encoded updates to be shared across subscribers unchanged.
#[derive(Clone, Debug)]
pub struct Select<K> {
    pub ticket: Ticket,
    pub keys: Vec<K>,
}
pub struct Selection<K, T> {
    next: u64,
    ack: u64,
    values: BTreeMap<K, (u64, T)>,
}
impl<K, T> Default for Selection<K, T> {
    fn default() -> Self {
        Self {
            next: 0,
            ack: 0,
            values: BTreeMap::new(),
        }
    }
}
impl<K: Ord + Clone, T: Default> Selection<K, T> {
    /// Backpressure leaves both the active set and its ticket untouched.
    pub fn select(
        &mut self,
        mut keys: Vec<K>,
        channel: &mut impl Channel<Select<K>>,
    ) -> Result<(), Select<K>> {
        keys.sort_unstable();
        keys.dedup();
        if self.values.keys().eq(keys.iter()) {
            return Ok(());
        }
        let generation = self
            .next
            .checked_add(1)
            .expect("selection sequence exhausted");
        channel.try_send(Select {
            ticket: Ticket(generation),
            keys: keys.clone(),
        })?;
        self.next = generation;
        self.values.retain(|k, _| keys.binary_search(k).is_ok());
        for key in keys {
            self.values
                .entry(key)
                .or_insert_with(|| (generation, T::default()));
        }
        Ok(())
    }
    pub fn acknowledge(&mut self, ticket: Ticket, accepted: bool) {
        if ticket.0 <= self.ack || ticket.0 > self.next {
            return;
        }
        self.ack = ticket.0;
        if !accepted {
            // The next accepted selection is a complete set replacement.
            // Keep its keys gated until that barrier arrives.
            if self.next == self.ack {
                self.values.clear()
            } else {
                for (start, _) in self.values.values_mut() {
                    *start = self.next;
                }
            }
        }
    }
    pub fn reset(&mut self) {
        self.values.clear();
        self.ack = self.next
    }
    pub fn incoming(&mut self, key: &K) -> Option<&mut T> {
        let (start, value) = self.values.get_mut(key)?;
        (*start <= self.ack).then_some(value)
    }
    pub fn items(&self) -> impl Iterator<Item = (&K, &T)> {
        self.values.iter().map(|(k, (_, v))| (k, v))
    }
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.values.values_mut().map(|(_, v)| v)
    }
}
