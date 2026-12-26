use std::time::{Duration, Instant};
use trepis::*;
#[test]
fn lost_delta_requires_reset_and_old_projection_cannot_overwrite_newer_one() {
    let graph = trellis::Graph::new();
    let mut view = Mirror::new(&graph, "viewport", vec![0], 1);
    let old = view.snapshot();
    let ticket = view.ticket();
    view.apply(ticket, 1, 2, |root| {
        root[0] = 2;
        true
    })
    .unwrap();
    assert_eq!(old[0], 0);
    assert_eq!(view[0], 2);
    assert_eq!(view.apply(ticket, 3, 4, |_| panic!()), Err(Rejected::Gap));
    assert_eq!(view.live().snapshot().connection, Connection::Resync);
    assert_eq!(view.replace(ticket, vec![3], 3), Err(Rejected::Stale));
    view.replace(view.ticket(), vec![5], 5).unwrap();
    assert_eq!(view[0], 5);
}
#[derive(Default)]
struct Transport {
    sent: Vec<Subscription<(u8, u8)>>,
    blocked: bool,
}
impl Channel<Subscription<(u8, u8)>> for Transport {
    fn try_send(&mut self, m: Subscription<(u8, u8)>) -> Result<(), Subscription<(u8, u8)>> {
        if self.blocked {
            return Err(m);
        }
        self.sent.push(m);
        Ok(())
    }
}
#[test]
fn shared_demand_is_fenced_by_context_and_detach_is_retryable() {
    let mut transport = Transport::default();
    let mut demand = Demand::new(Duration::from_secs(1));
    let now = Instant::now();
    let ticket = demand.acquire((1, 1), &mut transport).unwrap();
    assert_eq!(demand.acquire((1, 1), &mut transport), Some(ticket));
    assert_ne!(demand.acquire((2, 1), &mut transport), Some(ticket));
    assert_eq!(transport.sent.len(), 2);
    demand.release(&(1, 1), ticket, now);
    demand.release(&(1, 1), ticket, now);
    demand.expire(now, &mut transport);
    assert_eq!(transport.sent.len(), 2);
    transport.blocked = true;
    demand.expire(now + Duration::from_secs(2), &mut transport);
    assert!(demand.current(&(1, 1), ticket));
    transport.blocked = false;
    demand.expire(now + Duration::from_secs(2), &mut transport);
    assert!(!demand.current(&(1, 1), ticket));
    assert_ne!(demand.acquire((1, 1), &mut transport), Some(ticket));
}
#[test]
fn overlapping_scroll_retains_items_and_distinguishes_absence() {
    let mut p = Projection::default();
    let t = p.select(0..10, 2..5);
    p.fill(t, 4, "a").unwrap();
    p.select(3..13, 4..7);
    assert!(p.fill(t, 5, "b").is_err());
    assert_eq!(p.get(2), Item::Evicted);
    assert_eq!(p.get(4), Item::Loaded(&"a"));
    assert_eq!(p.get(5), Item::Unloaded);
    assert_eq!(p.get(13), Item::Absent);
    assert_eq!(
        pages([10..14, 2..5, 3..7].into_iter(), 6),
        vec![2, 3, 4, 5, 6, 10]
    );
}
#[derive(Debug)]
struct Operation(u32);
impl Intent for Operation {
    type Id = u32;
    fn id(&self) -> u32 {
        self.0
    }
    fn cost(&self) -> usize {
        4
    }
}
#[test]
fn reflection_is_ordered_and_separate_from_revisions() {
    let mut queue = Outbox::new(100, 8);
    assert_eq!(queue.admit(Operation(65)).unwrap(), 1);
    queue.admit(Operation(66)).unwrap();
    queue.disconnect();
    assert!(queue.admit(Operation(67)).is_err());
    assert!(!queue.reflect(66));
    assert!(queue.reflect(65));
    assert!(!queue.reflect(65));
    assert_eq!(queue.confirmed(), 1);
    assert_eq!(queue.admit(Operation(67)).unwrap(), 3);
    assert!(queue.reflect(66));
    assert!(queue.reflect(67));
    assert_eq!(queue.bytes(), 0);
}
#[test]
fn ordered_selection_gates_reintroduced_keys_and_preserves_overlap() {
    #[derive(Default)]
    struct Link {
        busy: bool,
        sent: Vec<Ticket>,
    }
    impl Channel<Select<u32>> for Link {
        fn try_send(&mut self, message: Select<u32>) -> Result<(), Select<u32>> {
            if self.busy {
                return Err(message);
            }
            self.sent.push(message.ticket);
            Ok(())
        }
    }
    let mut link = Link::default();
    let mut pages = Selection::<u32, usize>::default();
    pages.select(vec![1, 2], &mut link).unwrap();
    assert_eq!(pages.incoming(&1), None);
    pages.acknowledge(link.sent[0], true);
    *pages.incoming(&2).unwrap() = 7;
    link.busy = true;
    assert!(pages.select(vec![2], &mut link).is_err());
    assert!(pages.incoming(&1).is_some());
    link.busy = false;
    pages.select(vec![2], &mut link).unwrap();
    pages.select(vec![2, 1], &mut link).unwrap();
    pages.acknowledge(link.sent[1], true);
    assert_eq!(pages.incoming(&1), None);
    assert_eq!(pages.incoming(&2).copied(), Some(7));
    pages.acknowledge(link.sent[2], true);
    assert!(pages.incoming(&1).is_some());
    pages.reset();
    pages.select(vec![1], &mut link).unwrap();
    pages.acknowledge(link.sent[2], true);
    assert_eq!(pages.incoming(&1), None);
}
enum History {}
impl Schema for History {
    type Identity = (u32, u32);
    type State = String;
    type Version = u64;
}
#[test]
fn detached_immutable_roots_are_bounded_and_epoch_fenced() {
    let graph = trellis::Graph::new();
    let reference = PublicationRef::<History>::new((42, 1));
    let mut cache = Detached::new(3, 100);
    let make = || reference.mirror(&graph, "history", "abc".into(), 7);
    let mut first = make();
    let old = first.ticket();
    assert_eq!(
        first.accept(PublicationRef::new((42, 2)), old, "wrong".into(), 8),
        Err(Rejected::Stale)
    );
    cache.retain(1, first, 70);
    cache.retain(2, make(), 50);
    assert_eq!(cache.bytes(), 50);
    assert!(cache.take(&1).is_none());
    let mut second = cache.take(&2).unwrap();
    assert_eq!(cache.bytes(), 0);
    assert_eq!(
        second.accept(reference, old, "late".into(), 9),
        Err(Rejected::Stale)
    );
    assert_eq!(
        second.live().snapshot().connection,
        Connection::Disconnected
    );
    second
        .accept(reference, second.ticket(), "now".into(), 9)
        .unwrap();
    assert_eq!(second.as_str(), "now");
}
#[test]
fn windows_use_stable_coordinates_and_reject_unrequested_rows() {
    let anchor = Window::Anchor {
        key: 42,
        offset: -4,
        count: 10,
    };
    assert_eq!(anchor.resolve(10..99, |_| Some(12)), Some(10..18));
    assert_eq!(anchor.resolve(13..99, |_| Some(12)), None);
    assert_eq!(
        Window::Tail { count: 30 }.resolve(100..124, |_: ()| None),
        Some(100..124)
    );
    let mut p = Projection::default();
    let t = p.select(0..100, 10..15);
    assert!(p.fill(t, 15, 42).is_err());
}

#[test]
fn overlapping_authority_projections_share_work_retry_and_fence_old_leases() {
    let mut next = 0;
    let mut mint = || {
        next += 1;
        next
    };
    let mut a = Selected::default();
    let mut b = Selected::default();
    a.replace([1, 2, 2], &mut mint);
    b.replace([2, 3], &mut mint);
    let before = Audience::collect([(0, &a), (1, &b)]);
    a.replace([1], &mut mint);
    a.replace([1, 2], &mut mint);
    let after = Audience::collect([(0, &a), (1, &b)]);
    let mut cache = ProjectionCache::default();
    let mut computed = 0;
    let mut delivered = Vec::new();
    for (v, audience, blocked) in [
        (1, &before, true),
        (1, &after, false),
        (1, &after, false),
        (2, &after, false),
    ] {
        cache.refresh(
            v,
            audience,
            || false,
            |k| {
                computed += 1;
                Some(*k * 10)
            },
            |key, &id, lease, value| {
                if (blocked && *key == 3) || ![&a, &b][id].current(key, lease) {
                    return false;
                }
                delivered.push((id, *value));
                true
            },
        );
    }
    assert_eq!(computed, 6);
    assert_eq!(
        delivered,
        [
            (0, 10),
            (1, 20),
            (0, 20),
            (1, 30),
            (0, 10),
            (0, 20),
            (1, 20),
            (1, 30)
        ]
    );
}

#[test]
fn dispatch_limits_admit_one_large_head_and_reject_non_prefix_receipts() {
    struct Op(usize, usize);
    impl Intent for Op {
        type Id = usize;
        fn id(&self) -> usize {
            self.0
        }
        fn cost(&self) -> usize {
            self.1
        }
    }
    let mut out = Outbox::new(8, 1024);
    for (i, size) in [200, 30, 40, 5].into_iter().enumerate() {
        assert!(out.admit(Op(i, size)).is_ok())
    }
    assert_eq!(out.dispatchable(2, 64).unwrap().id(), 0);
    assert!(!out.sent(1));
    assert!(out.sent(0));
    assert!(out.dispatchable(2, 64).is_none());
    assert!(!out.reflect(1));
    assert!(out.reflect(0));
    assert!(out.sent(1));
    assert!(out.dispatchable(2, 64).is_none());
    assert!(out.sent(2));
    assert!(out.dispatchable(2, 128).is_none());
    assert!(out.reflect(1));
    assert_eq!(out.dispatchable(2, 64).unwrap().id(), 3);
    out.disconnect();
    assert_eq!(out.dispatchable(2, 64).unwrap().id(), 2);
}

#[test]
fn recovery_covers_only_the_prefix_pending_at_disconnect() {
    let mut queue = Outbox::new(100, 1024);
    queue.disconnect();
    queue.admit(Operation(1)).unwrap();
    assert!(!queue.recovering());
    queue.admit(Operation(2)).unwrap();
    assert!(queue.sent(1));

    queue.disconnect();
    queue.admit(Operation(3)).unwrap();
    assert!(!queue.reflect(2));
    assert!(queue.reflect(1));
    assert!(!queue.reflect(1));
    assert!(queue.recovering());

    // A second failure before the prefix settles must keep operation 2, and
    // conservatively covers the later admission too.
    queue.disconnect();
    queue.admit(Operation(4)).unwrap();
    assert!(queue.reflect(2));
    assert!(queue.recovering());
    assert!(queue.reflect(3));
    assert!(!queue.recovering());
    assert_eq!(queue.len(), 1);

    assert!(queue.reflect(4));
    queue.admit(Operation(5)).unwrap();
    assert!(!queue.recovering());
}
