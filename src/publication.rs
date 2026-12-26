//! A schema defines the local shape, not a particular channel or codec.
//! Identity includes the history epoch. A host can mint a fresh identifier on
//! discontinuity, or use a (resource, epoch) pair for reusable identifiers.
use super::*;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;

pub trait Schema {
    type Identity: Copy + Eq;
    type State;
    type Version: Copy + Eq;
}
#[derive(Serialize, Deserialize)]
#[serde(
    transparent,
    bound(
        serialize = "S::Identity: Serialize",
        deserialize = "S::Identity: Deserialize<'de>"
    )
)]
pub struct PublicationRef<S: Schema> {
    pub identity: S::Identity,
    schema: PhantomData<fn() -> S>,
}
impl<S: Schema> Copy for PublicationRef<S> {}
impl<S: Schema> Clone for PublicationRef<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: Schema> PartialEq for PublicationRef<S> {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
    }
}
impl<S: Schema> Eq for PublicationRef<S> {}
impl<S: Schema> PublicationRef<S> {
    pub const fn new(identity: S::Identity) -> Self {
        Self {
            identity,
            schema: PhantomData,
        }
    }
    /// Register under the same lock used by publishers. Until the initial
    /// snapshot is queued, attached() will account for all invalidations.
    pub fn begin(self) -> Feed<S> {
        Feed {
            source: self,
            pending: true,
            sent: None,
        }
    }
    pub fn mirror(
        self,
        graph: &Graph,
        name: impl Into<Arc<str>>,
        state: S::State,
        version: S::Version,
    ) -> Published<S> {
        Published {
            reference: self,
            mirror: Mirror::new(graph, name, state, version),
        }
    }
}
/// Authority end of a pull subscription. Queue an invalidation only on
/// true. The transport must preserve ordering within the subscription and
/// terminate the lease on enqueue failure. Versions include epoch identity
/// via the reference and cannot be recycled within that epoch.
pub struct Feed<S: Schema> {
    source: PublicationRef<S>,
    pending: bool,
    sent: Option<S::Version>,
}
impl<S: Schema> Feed<S> {
    pub fn reference(&self) -> PublicationRef<S> {
        self.source
    }
    #[must_use]
    pub fn invalidate(&mut self) -> bool {
        !std::mem::replace(&mut self.pending, true)
    }
    #[must_use]
    pub fn attached(&mut self, queued: S::Version, current: S::Version) -> bool {
        self.sent = Some(queued);
        self.pending = queued != current;
        self.pending
    }
    /// Only a base proven by both sides can seed a delta. Switching to an
    /// unrelated projection (None) discards continuity in either direction.
    pub fn advance(
        &mut self,
        acknowledged: Option<S::Version>,
        next: Option<S::Version>,
    ) -> Option<S::Version> {
        self.pending = false;
        let prior = std::mem::replace(&mut self.sent, next);
        next.and(acknowledged).filter(|r| Some(*r) == prior)
    }
}
#[test]
fn feed_closes_attachment_race_coalesces_and_requires_base_proof() {
    enum Camera {}
    impl Schema for Camera {
        type Identity = u8;
        type State = Vec<u8>;
        type Version = u64;
    }
    let mut feed = PublicationRef::<Camera>::new(1).begin();
    assert!(!feed.invalidate());
    assert!(feed.attached(1, 2));
    assert!(!feed.invalidate());
    assert_eq!(feed.advance(Some(1), Some(3)), Some(1));
    assert!(feed.invalidate());
    assert!(!feed.invalidate());
    assert_eq!(feed.advance(Some(2), Some(4)), None);
    assert_eq!(feed.advance(Some(4), None), None);
    assert_eq!(feed.advance(Some(4), Some(5)), None);
    assert!(!feed.attached(5, 5));
    assert!(feed.invalidate());
}

pub struct Published<S: Schema> {
    reference: PublicationRef<S>,
    mirror: Mirror<S::State, S::Version>,
}
impl<S: Schema> Published<S> {
    pub fn reference(&self) -> PublicationRef<S> {
        self.reference
    }
    pub fn accept(
        &mut self,
        source: PublicationRef<S>,
        ticket: Ticket,
        value: S::State,
        version: S::Version,
    ) -> Result<(), Rejected> {
        if source != self.reference {
            return Err(Rejected::Stale);
        }
        self.mirror.replace(ticket, value, version)
    }
}
impl<S: Schema> Deref for Published<S> {
    type Target = Mirror<S::State, S::Version>;
    fn deref(&self) -> &Self::Target {
        &self.mirror
    }
}
impl<S: Schema> std::ops::DerefMut for Published<S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.mirror
    }
}

/// A dependent mutation can only follow its specified committed predecessor.
/// Independent single-shot commands do not need a replica log.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Operation<R, I> {
    pub replica: R,
    pub sequence: u64,
    pub predecessor: Option<I>,
}
impl<R: Eq, I: Eq> Operation<R, I> {
    pub fn follows(&self, last: Option<(&Self, I)>) -> bool {
        if self.sequence == 0 {
            return false;
        }
        match last {
            Some((previous, id)) => {
                self.replica == previous.replica
                    && previous.sequence.checked_add(1) == Some(self.sequence)
                    && self.predecessor.as_ref().is_none_or(|p| p == &id)
            }
            // When older outcomes have aged out, independent intents can
            // start a new segment. Hosts must still prove their exact base.
            None => self.predecessor.is_none(),
        }
    }
}

/// Bounded detached roots. No active consumers or writable replicas belong
/// here. Resume always requires authority validation of identity and version.
pub struct Detached<K, S: Schema> {
    entries: VecDeque<(K, Published<S>, usize)>,
    bytes: usize,
    limit: usize,
    count: usize,
}
impl<K: Eq, S: Schema> Detached<K, S> {
    pub fn new(count: usize, limit: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: 0,
            limit,
            count,
        }
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn take(&mut self, key: &K) -> Option<Published<S>> {
        let index = self.entries.iter().position(|(k, _, _)| k == key)?;
        let (_, value, cost) = self.entries.remove(index)?;
        self.bytes -= cost;
        Some(value)
    }
    pub fn retain(&mut self, key: K, mut root: Published<S>, cost: usize) {
        self.take(&key);
        if cost > self.limit || self.count == 0 {
            return;
        }
        root.invalidate(Connection::Disconnected);
        while self.entries.len() >= self.count || self.bytes > self.limit - cost {
            self.bytes -= self.entries.pop_front().unwrap().2;
        }
        self.entries.push_back((key, root, cost));
        self.bytes += cost;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Window<K> {
    Range { start: u64, count: u32 },
    Anchor { key: K, offset: i64, count: u32 },
    Tail { count: u32 },
}
impl<K> Window<K> {
    pub fn resolve(
        self,
        extent: Range<u64>,
        locate: impl FnOnce(K) -> Option<u64>,
    ) -> Option<Range<u64>> {
        if extent.start > extent.end {
            return None;
        }
        let (start, count) = match self {
            Self::Range { start, count } => (start, count),
            Self::Tail { count } => (extent.end.saturating_sub(u64::from(count)), count),
            Self::Anchor { key, offset, count } => {
                let index = locate(key)?;
                if !extent.contains(&index) {
                    return None;
                }
                (index.saturating_add_signed(offset), count)
            }
        };
        Some(
            start.clamp(extent.start, extent.end)
                ..start
                    .saturating_add(u64::from(count))
                    .clamp(extent.start, extent.end),
        )
    }
}
